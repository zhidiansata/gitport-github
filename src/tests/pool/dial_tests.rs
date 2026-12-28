use crate::robot::hands::claim_dial;
use std::sync::atomic::{AtomicUsize, Ordering};

/// 全局认领互斥:同一 IP 首次认领成功,重复认领被拒;不同 IP 不受影响;守卫丢弃即归还。
#[test]
fn claim_dial_excludes_peer() {
    let first = claim_dial("1.2.3.4");
    assert!(first.is_some(), "首次认领应成功");
    assert!(claim_dial("1.2.3.4").is_none(), "重复认领应被拒");
    let other = claim_dial("5.6.7.8");
    assert!(other.is_some(), "不同 IP 不受影响");
    drop(first);
    let again = claim_dial("1.2.3.4");
    assert!(again.is_some(), "守卫丢弃后应可再次认领");
    drop(other);
}

/// 并发竞争：两线程对同一 IP 各认领 5000 次且不中途释放，成功总数恰为 1。
#[test]
fn claim_dial_race_yields_exactly_one_winner() {
    let ok = std::sync::Arc::new(AtomicUsize::new(0));
    let held = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let ok = ok.clone();
        let held = held.clone();
        handles.push(std::thread::spawn(move || {
            for _ in 0..5000 {
                if let Some(claim) = claim_dial("10.0.0.1") {
                    ok.fetch_add(1, Ordering::Relaxed);
                    held.lock().unwrap().push(claim);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(
        ok.load(Ordering::Relaxed),
        1,
        "并发认领同一 IP 必须恰有一个胜者"
    );
    held.lock().unwrap().clear();
    assert!(claim_dial("10.0.0.1").is_some(), "守卫丢弃后应已释放");
}

/// 持有认领的任务被 abort 时，守卫随之析构并归还 IP。
#[test]
fn claim_released_when_task_aborted() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _claim = claim_dial("9.9.9.9").expect("首次认领应成功");
            let _ = ready_tx.send(());
            std::future::pending::<()>().await;
        });
        ready_rx.await.unwrap();
        assert!(claim_dial("9.9.9.9").is_none(), "持有期间应被占");
        handle.abort();
        let _ = handle.await;
        assert!(claim_dial("9.9.9.9").is_some(), "abort 后守卫应自动释放");
    });
}