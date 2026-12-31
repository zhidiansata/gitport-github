//! 连接池：只做通道账本（收录、查找、摘除与闲置退役）。

use crate::base::{lock, now_ms, LogFn};
use bytes::Bytes;
use h2::client::SendRequest;
use std::collections::HashMap;
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, Mutex};

/// 一条连接供该 IP 所有路由键共用。
#[derive(Clone)]
pub struct H2Upstream {
    pub ip: String,
    /// 进程内唯一 ID，驱动按它自摘出池。
    pub id: u64,
    /// 可服务的 host 名单，取通道时按它匹配。
    pub hosts: Vec<String>,
    /// 在途流数，发请求 +1，收尾 -1。
    pub inflight: Arc<AtomicU32>,
    /// 关闭信号，供竞速落败腿立即断开。
    pub close: Arc<tokio::sync::Notify>,
    pub(crate) send: SendRequest<Bytes>,
}

/// 进程内通道 ID 发号器。
pub(crate) static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl H2Upstream {
    /// 新建通道：自增 id、清零在途数并重置关闭信号。
    pub(crate) fn new(ip: String, hosts: Vec<String>, send: SendRequest<Bytes>) -> Self {
        Self {
            ip,
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            hosts,
            inflight: Arc::new(AtomicU32::new(0)),
            close: Arc::new(tokio::sync::Notify::new()),
            send,
        }
    }
}

/// 连接及其最近使用时刻。
pub(crate) struct ConnSlot {
    pub(crate) up: H2Upstream,
    /// 最后使用时刻，开流刷新。
    pub(crate) last_used: u64,
}

/// 池按通道 id 记账。
static CONN_POOL: std::sync::OnceLock<Mutex<HashMap<u64, ConnSlot>>> = std::sync::OnceLock::new();
pub(crate) fn conn_pool() -> &'static Mutex<HashMap<u64, ConnSlot>> {
    CONN_POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn now_secs() -> u64 {
    now_ms() / 1000
}

/// 按使用说明匹配可用通道，命中即刷新 last_used；表外 host 走精确相等。
pub fn cached_for_host(host: &str) -> Option<H2Upstream> {
    let mut g = lock(conn_pool());
    let now = now_secs();
    for c in g.values_mut() {
        if c.up.hosts.iter().any(|h| crate::robot::route::rule_matches_host(h, host)) {
            c.last_used = now;
            return Some(c.up.clone());
        }
    }
    None
}

/// 按 id 直存新通道，不去重。
pub fn store_h2(up: H2Upstream) -> H2Upstream {
    let mut g = lock(conn_pool());
    let keep = up.clone();
    g.insert(up.id, ConnSlot {
        up,
        last_used: now_secs(),
    });
    keep
}

/// 按 id 摘除通道并通知驱动退出。
pub fn drop_h2_id(id: u64) {
    let close = {
        let mut g = lock(conn_pool());
        g.remove(&id).map(|c| c.up.close)
    };
    if let Some(c) = close {
        c.notify_one();
    }
}

/// 返回 (闲置秒数, 在途流数)，不在池中为 (0,0)。
fn conn_probe_state(id: u64) -> (u64, u32) {
    let g = lock(conn_pool());
    match g.get(&id) {
        Some(c) => (
            now_secs().saturating_sub(c.last_used),
            c.up.inflight.load(std::sync::atomic::Ordering::Relaxed),
        ),
        None => (0, 0),
    }
}

/// 连接看护任务：关闭信号或闲置 20s 即焚。
pub(crate) struct ConnDriver<T> {
    pub(crate) ip: String,
    pub(crate) id: u64,
    pub(crate) conn: h2::client::Connection<T, Bytes>,
    pub(crate) session: bool,
    /// 竞速落败时立即断开。
    pub(crate) close: Arc<tokio::sync::Notify>,
    pub(crate) log: LogFn,
}

pub(crate) fn spawn_conn_driver<T>(d: ConnDriver<T>)
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let ConnDriver {
        ip,
        id,
        conn,
        session,
        close,
        log,
    } = d;
    tokio::spawn(async move {
        let mut conn = Box::pin(conn);
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        tick.tick().await; // interval 首拍立即完成，吞掉
        let why: &str = loop {
            tokio::select! {
                _ = &mut conn => break "对端关闭",
                _ = close.notified() => break "主动关闭",
                _ = tick.tick() => {
                    // 闲置 20s 且无在途流即焚。
                    let (idle, inflight) = conn_probe_state(id);
                    if inflight == 0 && idle >= crate::base::CONN_IDLE_RETIRE_SECS {
                        break "闲置用毕丢弃";
                    }
                }
            }
        };
        // 退出时按 id 自摘，重复摘除无副作用。
        drop_h2_id(id);
        if session {
            log(&format!("[会话通道] {ip}#{id} 断开出池({why})"));
        }
    });
}

/* ---------- per-host 建造登记（同 host 只放一个拨号，其余排队） ---------- */

/// per-host 建造锁表容量上限。
const BUILD_LOCK_CAP: usize = 1024;

/// per-host 建造锁：未命中只放一个拨号，其余在此排队。
static BUILD_LOCKS: std::sync::OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    std::sync::OnceLock::new();

fn build_lock(host: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut g = BUILD_LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if g.len() >= BUILD_LOCK_CAP {
        // 只保留仍被引用的锁。
        g.retain(|_, l| Arc::strong_count(l) > 1);
    }
    g.entry(host.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// 等轮到我来建这个 host 的通道；守卫析构即放锁，不设超时。
pub async fn wait_host_turn(host: &str) -> tokio::sync::OwnedMutexGuard<()> {
    build_lock(host).lock_owned().await
}

/// 串行执行测试，避免争用全局路由表。
#[cfg(test)]
pub(crate) static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
#[path = "tests/server/upstream_conn_slot_tests.rs"]
mod conn_slot_tests;

#[cfg(test)]
#[path = "tests/pool/dial_tests.rs"]
mod dial_tests;

#[cfg(test)]
#[path = "tests/pool/mod.rs"]
mod tests;
