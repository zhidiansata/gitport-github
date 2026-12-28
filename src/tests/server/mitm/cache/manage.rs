//! 顺带清扫钉子：入库路径的一小时节流判定、删除条目、keep 超 7 天清理；每个用例独立临时缓存库，全局状态用例共用一把锁串行。

use super::*;
use super::super::cache_db;
use super::super::tmpdir;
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

/// 节流判定钉子：从未清扫（0）视为到期；一小时内不重复触发；满一小时触发。
#[test]
fn keep_sweep_due_throttles() {
    assert!(keep_sweep_due(0, 1000), "从未清扫必须触发");
    assert!(!keep_sweep_due(1000, 1000 + 3_599_999), "一小时内不许重复触发");
    assert!(keep_sweep_due(1000, 1000 + 3_600_000), "满一小时触发");
}

/// 首页过期条目删除：remove 直接删库中条目，下一次请求未命中随请求存新。
#[test]
fn remove_deletes_entry() {
    let (dir, _g) = own_dir("home-exp");
    let url = "https://github.com/";
    let _ = put(url, "github.com", 200, &html_hdrs(), b"<html></html>");
    assert!(cache_db::get(url).is_some(), "入库后应命中");
    cache_db::delete(url).expect("删除应成功");
    assert!(cache_db::get(url).is_none(), "过期的首页条目必须被删除");
    assert_eq!(cache_db::test_support::test_table_counts(), (0, 0), "两张表同事务删干净");
    cleanup(&dir);
}

/// keep 清扫钉子：created_at 超 7 天的清掉，新近的不动。
#[test]
fn sweep_keep_deletes_only_old_entries() {
    let (dir, _g) = own_dir("keep-sweep");
    let old_url = "https://github.com/old";
    let fresh_url = "https://github.com/fresh";
    let _ = put(old_url, "github.com", 200, &html_hdrs(), b"<html>old</html>");
    let _ = put(fresh_url, "github.com", 200, &html_hdrs(), b"<html>fresh</html>");
    let past = crate::util::now_ms().saturating_sub(8 * 24 * 3600 * 1000);
    cache_db::test_support::test_set_created(old_url, past);
    sweep_keep();
    assert!(cache_db::get(old_url).is_none(), "created_at 超 7 天的 keep 条目应被清扫");
    assert!(cache_db::get(fresh_url).is_some(), "新近的 keep 条目必须保留");
    assert_eq!(cache_db::test_support::test_table_counts(), (1, 1), "清扫后两表仍一致");
    cleanup(&dir);
}