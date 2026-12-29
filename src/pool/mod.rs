//! 连接池：管理通道收录、分配与闲置焚毁。
pub mod ledger {
//! h2 通道账本：按使用说明分配连接，闲置自动焚毁。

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

/// 按使用说明匹配可用通道，表外 host 走精确相等。
pub fn cached_for_host(host: &str) -> Option<H2Upstream> {
    let g = lock(conn_pool());
    for c in g.values() {
        if c.up.hosts.iter().any(|h| crate::robot::route::rule_matches_host(h, host)) {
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

#[cfg(test)]
#[path = "../../tests/server/upstream_conn_slot_tests.rs"]
mod tests;
}

use crate::base::LogFn;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::robot::route;
pub use crate::robot::hands::cursor_note;

/// 串行执行测试，避免争用全局路由表。
#[cfg(test)]
pub(crate) static TEST_LOCK: Mutex<()> = Mutex::new(());

/* ---------- 通道池统一入口 ---------- */

/// per-host 建造锁，未命中只放一个拨号。
static BUILD_LOCKS: std::sync::OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    std::sync::OnceLock::new();

/// 建造等待与建造过程上界 15s。
pub(crate) const BUILD_WAIT_SECS: u64 = 15;

/// 建造锁表容量上限。
const BUILD_LOCK_CAP: usize = 1024;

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

/// 建造等待超时统一文案（在途等待/总窗两处超时共用）。
fn build_timeout_err(host: &str) -> String {
    format!("{host} 建造在途等待超时({BUILD_WAIT_SECS}s), 走兜底")
}

/// 等待建造锁，超时或窗口耗尽报错。
async fn wait_turn<'a>(
    host: &str,
    gate: &'a Arc<tokio::sync::Mutex<()>>,
    deadline: Instant,
) -> Result<tokio::sync::MutexGuard<'a, ()>, String> {
    let wait = deadline.saturating_duration_since(Instant::now());
    // 窗口耗尽后不再等锁。
    if wait.is_zero() {
        return Err(build_timeout_err(host));
    }
    match tokio::time::timeout(wait, gate.lock()).await {
        Ok(g) => Ok(g),
        Err(_) => Err(build_timeout_err(host)),
    }
}

/// 统一获取通道：复用或新建，fresh 仅用于失败归因。
pub async fn get_or_build(
    host: &str,
    log: &LogFn,
) -> Result<(crate::pool::ledger::H2Upstream, bool), String> {
    // 池内命中即复用，h2 会在服务端配额上排队。
    if let Some(up) = ledger::cached_for_host(host) {
        return Ok((up, false));
    }

    // 排队等待在途建造，唤醒后双检。
    let gate = build_lock(host);
    let deadline = Instant::now() + Duration::from_secs(BUILD_WAIT_SECS);
    loop {
        if let Some(up) = ledger::cached_for_host(host) {
            return Ok((up, false)); // 排队期间被喂饱了
        }
        let _guard = wait_turn(host, &gate, deadline).await?;
        // 双检池内是否已建成。
        if let Some(up) = ledger::cached_for_host(host) {
            return Ok((up, false));
        }
        // 建造同样受硬窗限制。
        let remain = deadline.saturating_duration_since(Instant::now());
        if remain.is_zero() {
            return Err(build_timeout_err(host));
        }
        match tokio::time::timeout(remain, crate::robot::build(host, log, true)).await {
            Ok(Err(e)) if e == crate::robot::ERR_ALL_CLAIMED => {
                // 候选全被认领时松锁，50ms 后重查。
                drop(_guard);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            Ok(r) => return Ok((r?, true)),
            Err(_) => {
                return Err(format!(
                    "{host} 建造总窗超时({BUILD_WAIT_SECS}s), 走兜底(串发后台继续)"
                ));
            }
        }
    }
}

/// 失败记账：摘通道、清游标并把该 IP 延迟清零沉底。
pub async fn note_failure(host: &str, ip: &str, id: Option<u64>) {
    if let Some(id) = id {
        ledger::drop_h2_id(id);
    }
    crate::robot::hands::cursor_clear(host);
    route::set_latency(ip, 0);
}

#[cfg(test)]
#[path = "../tests/pool/dial_tests.rs"]
mod dial_tests;

#[cfg(test)]
#[path = "../tests/pool/mod.rs"]
mod tests;
