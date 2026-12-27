//! 管：按需唤起的维修包（无常驻任务）——首页过期由取命中唤起（见 take.rs），超限淘汰由入库同事务处理（见 cache_db.rs）；
//! 清扫按节流唤起：距上次超 10 分钟，原子抢占只赢一个，闲时不空转；过期判定读 cache.db 的 meta.created_at，清理由写线程同事务删 blob+meta。

use super::store;
use crate::util::LogFn;

/// 清扫周期 10 分钟：距上次超这个数才真跑一轮。
const SWEEP_INTERVAL_MS: u64 = 600_000;

static LAST_SWEEP_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// 节流判定（纯函数供钉子）：从未清扫过，或距上次已满一个周期。
fn sweep_due(last_ms: u64, now_ms: u64) -> bool {
    last_ms == 0 || now_ms.saturating_sub(last_ms) >= SWEEP_INTERVAL_MS
}

/// 按需唤起一轮清扫（取的路径上调）：原子抢占，并发只赢一个，其余直接返回。
pub(in crate::server::mitm) fn sweep_if_due(log: &LogFn) {
    let now = crate::util::now_ms();
    let last = LAST_SWEEP_MS.load(std::sync::atomic::Ordering::Relaxed);
    if !sweep_due(last, now) {
        return;
    }
    // 抢占：CAS 失败 = 别的请求刚抢到，本轮它跑。
    if LAST_SWEEP_MS
        .compare_exchange(
            last,
            now,
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
        )
        .is_err()
    {
        return;
    }
    let log2 = log.clone();
    // 清扫交给缓存库写线程执行（keep 超 7 天同事务删 blob+meta）；资产夹层不在这里扫（超量淘汰由入库时同事务处理）。
    tokio::task::spawn_blocking(move || {
        store::sweep_keep();
        (log2)("[缓存] 后台清扫一轮完成");
    });
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/manage.rs"]
mod manage_tests;
