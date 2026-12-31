//! 取通道门面：复用池内通道或发起建造；同 host 建造排队登记归 pool 账本。

use super::{build, cursor_clear, route, ERR_ALL_CLAIMED};
use crate::base::LogFn;
use crate::pool as ledger;
use std::time::Duration;

/// 统一获取通道：复用或新建，fresh 仅用于失败归因。
pub async fn get_or_build(
    host: &str,
    log: &LogFn,
) -> Result<(crate::pool::H2Upstream, bool), String> {
    // 排队等待在途建造，唤醒后双检。
    loop {
        if let Some(up) = ledger::cached_for_host(host) {
            return Ok((up, false)); // 排队期间被喂饱了
        }
        let guard = ledger::wait_host_turn(host).await;
        // 双检池内是否已建成。
        if let Some(up) = ledger::cached_for_host(host) {
            return Ok((up, false));
        }
        match build(host, log, true).await {
            Err(e) if e == ERR_ALL_CLAIMED => {
                // 候选全被认领时松锁，50ms 后重查。
                drop(guard);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            r => return Ok((r?, true)),
        }
    }
}

/// 失败记账：摘通道、清游标并把该 IP 延迟清零沉底。
pub async fn note_failure(host: &str, ip: &str, id: Option<u64>) {
    if let Some(id) = id {
        ledger::drop_h2_id(id);
    }
    cursor_clear(host);
    route::set_latency(ip, 0);
}
