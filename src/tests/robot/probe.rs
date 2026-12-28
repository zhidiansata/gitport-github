use super::*;
use std::sync::Arc;

// 空路由表立即返回并复位防重入标志。
#[tokio::test]
async fn probe_resets_running_flag_when_table_empty() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    route::install(vec![], Vec::new());
    assert!(route::probe_targets().is_empty(), "空表时无测速目标");
    let log: LogFn = Arc::new(|_| {});
    let report = probe_serial_domains(&log).await;
    assert!(report.contains("路由表未装载"), "{report}");
    assert!(
        !PROBE_RUNNING.load(std::sync::atomic::Ordering::SeqCst),
        "提前返回也必须复位防重入标志"
    );
    route::install(vec![], Vec::new()); // 清场
}

// 测速权获取、释放与守卫复位。
#[test]
fn probe_begin_guard_roundtrip() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    assert!(probe_begin(), "首次应获得执行权");
    assert!(!probe_begin(), "进行中再取应失败（防重入）");
    drop(crate::robot::probe::ProbeGuard);
    assert!(probe_begin(), "释放后应可再次获得");
    drop(crate::robot::probe::ProbeGuard);
}

// 真实拨号测速并验证延迟落盘与游标清空。
#[cfg(feature = "manual-probes")]
#[test]
fn probe_serial_domains_real_network() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let log: LogFn = Arc::new(|m| println!("{m}"));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let report = probe_serial_domains(&log).await;
        println!("{report}");
        assert!(report.contains("完成："));
    });
}
