//! 连接池：管理通道收录、分配与闲置焚毁。
pub mod ledger;

use crate::util::LogFn;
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
