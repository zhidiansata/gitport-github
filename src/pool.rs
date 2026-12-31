//! 连接池：只做通道账本（收录、查找、摘除与闲置退役）。

use crate::base::{lock, now_ms, LogFn};
use crate::robot::h2client::H2ConnHandle;
use bytes::Bytes;
use h2::client::SendRequest;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, Mutex};

/// 池发给使用方的通道句柄：池账本字段（id、在途计数）＋机器人工具包交付的连接体。
#[derive(Clone)]
pub struct H2Upstream {
    /// 进程内唯一 ID，驱动按它自摘出池。
    pub id: u64,
    /// 在途流数，发请求 +1，收尾 -1；池回收巡检据此判断能否退役。
    pub inflight: Arc<AtomicU32>,
    /// 连接本身（ip、hosts、close、h2 发送端），robot 工具包定义。
    pub(crate) conn: H2ConnHandle,
}

impl Deref for H2Upstream {
    type Target = H2ConnHandle;
    fn deref(&self) -> &H2ConnHandle {
        &self.conn
    }
}

/// 进程内通道 ID 发号器。
pub(crate) static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl H2Upstream {
    /// 新建通道：池发号、清零在途数，连接体来自机器人拨号交付。
    pub(crate) fn new(ip: String, hosts: Vec<String>, send: SendRequest<Bytes>) -> Self {
        Self {
            id: NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            inflight: Arc::new(AtomicU32::new(0)),
            conn: H2ConnHandle::new(ip, hosts, send),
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
        g.remove(&id).map(|c| c.up.close.clone())
    };
    if let Some(c) = close {
        c.notify_one();
    }
}

/// 回收巡检一拍：`inflight == 0` 且闲置达上限即摘除并通知关闭。
fn sweep_idle() {
    let expired: Vec<u64> = {
        let g = lock(conn_pool());
        let now = now_secs();
        g.values()
            .filter(|c| {
                c.up.inflight.load(std::sync::atomic::Ordering::Relaxed) == 0
                    && now.saturating_sub(c.last_used) >= crate::base::CONN_IDLE_RETIRE_SECS
            })
            .map(|c| c.up.id)
            .collect()
    };
    for id in expired {
        drop_h2_id(id);
    }
}

/// 闲置回收后台巡检：每秒一拍，进程内只起一次。
fn ensure_idle_sweeper() {
    static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if STARTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        tick.tick().await; // interval 首拍立即完成，吞掉
        loop {
            tick.tick().await;
            sweep_idle();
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
async fn wait_host_turn(host: &str) -> tokio::sync::OwnedMutexGuard<()> {
    build_lock(host).lock_owned().await
}

/// 取通道唯一入口：有现成的直接给；否则排 per-host 队，轮到自己再查一次，
/// 仍没有就调机器人拨号，新连接入账并起纯看护。fresh 仅用于失败归因。
pub async fn get_or_build(host: &str, log: &LogFn) -> Result<(H2Upstream, bool), String> {
    ensure_idle_sweeper();
    if let Some(up) = cached_for_host(host) {
        return Ok((up, false));
    }
    let _guard = wait_host_turn(host).await;
    // 双检：排队期间别人可能已建成。
    if let Some(up) = cached_for_host(host) {
        return Ok((up, false));
    }
    let dc = crate::robot::dial_channel(host, log).await?;
    let up = store_h2(H2Upstream::new(dc.ip, dc.hosts, dc.send));
    let (id, ip, session) = (up.id, up.ip.clone(), dc.session);
    let log = log.clone();
    crate::robot::h2client::spawn_h2_driver(dc.conn, up.close.clone(), move |why| {
        drop_h2_id(id);
        if session {
            log(&format!("[会话通道] {ip}#{id} 断开出池({why})"));
        }
    });
    Ok((up, true))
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
