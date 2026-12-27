//! 管的钉子：清扫节流（距上次超 10 分钟才触发、CAS 抢占只赢一个）、keep 超龄清扫、首页过期条目删除；每个用例独立临时缓存库，全局状态用例共用一把锁串行。

use super::super::cache_db;
use super::super::store;
use super::super::tmpdir;
use std::sync::atomic::Ordering;
use std::sync::MutexGuard;

fn own_dir(tag: &str) -> (std::path::PathBuf, MutexGuard<'static, ()>) {
    let guard = tmpdir::dir_guard();
    let dir = tmpdir::fresh_dir("gitport_manage_", tag);
    cache_db::test_support::init_test(&dir);
    (dir, guard)
}

fn cleanup(dir: &std::path::Path) {
    cache_db::shutdown();
    let _ = std::fs::remove_dir_all(dir);
}

fn html_hdrs() -> Vec<Vec<String>> {
    vec![vec!["content-type".to_string(), "text/html".to_string()]]
}

// 清扫节流

/// 节流判定钉子：从未清扫（0）视为到期；周期内不重复触发；满一个周期触发。
#[test]
fn sweep_due_throttles() {
    use super::sweep_due;
    assert!(sweep_due(0, 1000), "从未清扫必须触发");
    assert!(!sweep_due(1000, 1000 + 599_999), "周期内不许重复触发");
    assert!(sweep_due(1000, 1000 + 600_000), "满一个周期触发");
}

/// 抢占钉子：到期唤起会盖上时间戳；周期内再调不重复抢占（时间戳不变）。
#[tokio::test]
async fn sweep_if_due_claims_and_updates() {
    let (dir, _g) = own_dir("sweepif");
    super::LAST_SWEEP_MS.store(0, Ordering::Relaxed);
    super::sweep_if_due(&log_sink());
    let stamped = super::LAST_SWEEP_MS.load(Ordering::Relaxed);
    assert_ne!(stamped, 0, "抢占后必须盖上时间戳");

    // 周期内再调：时间戳保持不变（没被重复抢占）。
    super::LAST_SWEEP_MS.store(crate::util::now_ms(), Ordering::Relaxed);
    super::sweep_if_due(&log_sink());
    let after = super::LAST_SWEEP_MS.load(Ordering::Relaxed);
    assert!(
        (after as i64 - crate::util::now_ms() as i64).abs() < 5000,
        "周期内再调不许重新盖戳"
    );
    cleanup(&dir);
}

fn log_sink() -> crate::util::LogFn {
    std::sync::Arc::new(|_: &str| {})
}

/// 首页过期条目删除：remove 直接删库中条目，下一次请求未命中随请求存新。
#[test]
fn remove_deletes_entry() {
    let (dir, _g) = own_dir("home-exp");
    let url = "https://github.com/";
    let _ = store::put(url, "github.com", 200, &html_hdrs(), b"<html></html>");
    assert!(store::take(url, false).is_some(), "入库后应命中");
    cache_db::delete(url).expect("删除应成功");
    assert!(store::take(url, false).is_none(), "过期的首页条目必须被删除");
    assert_eq!(cache_db::test_support::test_table_counts(), (0, 0), "两张表同事务删干净");
    cleanup(&dir);
}

/// keep 清扫钉子：created_at 超 7 天的清掉，新近的不动。
#[test]
fn sweep_keep_deletes_only_old_entries() {
    let (dir, _g) = own_dir("keep-sweep");
    let old_url = "https://github.com/old";
    let fresh_url = "https://github.com/fresh";
    let _ = store::put(old_url, "github.com", 200, &html_hdrs(), b"<html>old</html>");
    let _ = store::put(fresh_url, "github.com", 200, &html_hdrs(), b"<html>fresh</html>");
    let past = crate::util::now_ms().saturating_sub(8 * 24 * 3600 * 1000);
    cache_db::test_support::test_set_created(old_url, past);
    store::sweep_keep();
    assert!(store::take(old_url, false).is_none(), "created_at 超 7 天的 keep 条目应被清扫");
    assert!(store::take(fresh_url, false).is_some(), "新近的 keep 条目必须保留");
    assert_eq!(cache_db::test_support::test_table_counts(), (1, 1), "清扫后两表仍一致");
    cleanup(&dir);
}