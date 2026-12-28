//! 缓存库钉子：库持久化重开 / WAL 与增量 auto_vacuum / 并发入库不超删且两表一致 / 损坏库连同 WAL·SHM 一起隔离重建 / 分 shelf 容量隔离 / 坏条目自愈 / 旧版产物保留不动。

use super::*;
use super::super::store;
use super::super::tmpdir;
use super::super::{mark_touch, Cached};
use super::test_support::*;
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::sync::MutexGuard;

fn take(url: &str, _touch: bool) -> Option<(Cached, u64)> {
    let row = get(url)?;
    let ts = test_ts(url).unwrap_or(0);
    Some((
        Cached {
            status: 200,
            hdrs: row.headers,
            body: Bytes::from(row.body),
        },
        ts,
    ))
}

fn own(tag: &str) -> (std::path::PathBuf, MutexGuard<'static, ()>) {
    let guard = tmpdir::dir_guard();
    let dir = tmpdir::fresh_dir("gitport_db_", tag);
    init_test(&dir);
    (dir, guard)
}

fn cleanup(dir: &std::path::Path) {
    shutdown();
    let _ = std::fs::remove_dir_all(dir);
}

fn js_hdrs() -> Vec<Vec<String>> {
    vec![vec![
        "content-type".to_string(),
        "application/javascript".to_string(),
    ]]
}

/// 入库落库、shutdown 再开：数据仍在（不依赖任何 JSON 索引文件）。
#[test]
fn persists_across_reinit() {
    let (dir, _g) = own("persist");
    let url = "https://github.githubassets.com/assets/p.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"p");
    assert!(dir.join("cache.db").exists(), "应生成单文件 cache.db");
    assert!(!dir.join("cache_index.json").exists(), "不应再写 JSON 索引");
    shutdown();
    init_test(&dir);
    let (hit, _) = take(url, true).expect("重开后应命中");
    assert_eq!(hit.body, &b"p"[..]);
    cleanup(&dir);
}

/// 新库：WAL 模式 + 8192 页，不再设置 INCREMENTAL auto_vacuum。
#[test]
fn schema_uses_wal_without_incremental_autovacuum() {
    let (dir, _g) = own("schema");
    let conn = rusqlite::Connection::open(dir.join("cache.db")).unwrap();
    let av: i64 = conn.query_row("PRAGMA auto_vacuum", [], |r| r.get(0)).unwrap();
    assert_ne!(av, 2, "不应再启用 INCREMENTAL auto_vacuum");
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "wal", "日志模式应为 WAL");
    let page: i64 = conn.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
    assert_eq!(page, 8192, "新库页大小应为 8192");
    // WITHOUT ROWID 钉子：blob 表不存在 rowid 列，prepare 即报错；仍是 rowid 表则此处不报。
    let err = conn
        .prepare("SELECT rowid FROM blob LIMIT 0")
        .err()
        .expect("WITHOUT ROWID 表不应有 rowid 列");
    assert!(
        err.to_string().contains("no such column"),
        "应报 rowid 列不存在: {err}"
    );
    drop(conn);
    cleanup(&dir);
}

/// 并发入库超过上限：写线程串行淘汰，最终逻辑容量 ≤ floor（不会按并发数超删），blob 与 meta 行数一致。
#[test]
fn concurrent_puts_evict_without_overdelete_and_keep_tables_in_sync() {
    let (dir, _g) = own("concurrent");
    store::STORE_CAP_OVERRIDE.store(5_000, Ordering::Relaxed);
    let handles: Vec<_> = (0..12)
        .map(|i| {
            std::thread::spawn(move || {
                let url = format!("https://github.githubassets.com/assets/c{i}.js");
                let _ = store::put(
                    &url,
                    "github.githubassets.com",
                    200,
                    &js_hdrs(),
                    &[b'x'; 1_000],
                );
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let (n, bytes) = test_shelf_stats("assets/githubassets");
    let floor = 5_000 - 5_000 / 8; // 4375
    assert!(bytes <= floor as u64, "逻辑容量必须压到 floor 以内: {bytes} > {floor}");
    // 单条约 1043B：4 条约 4172B ≤ floor，5 条超 floor → 应正好保留 4 条，不许被并发淘汰多删成 1~2 条。
    assert_eq!(n, 4, "并发淘汰后应保留 4 条（实际 {n}）");
    assert_eq!(test_table_counts(), (n, n), "blob 与 meta 行数必须一致");
    store::STORE_CAP_OVERRIDE.store(0, Ordering::Relaxed);
    cleanup(&dir);
}

/// 损坏库恢复：主库/ WAL / SHM 三个文件一起改名为 .bad-*，然后重建空库；重建后可正常读写。
#[test]
fn corrupt_db_quarantines_db_wal_shm_and_rebuilds() {
    let (dir, _g) = own("corrupt");
    let url = "https://github.githubassets.com/assets/x.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"x");
    shutdown();
    std::fs::write(dir.join("cache.db"), b"this is not a sqlite database").unwrap();
    std::fs::write(dir.join("cache.db-wal"), b"junk-wal").unwrap();
    std::fs::write(dir.join("cache.db-shm"), b"junk-shm").unwrap();

    init_test(&dir);
    assert!(take(url, true).is_none(), "损坏库重建后旧条目应为空");
    let bad: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("cache.db.bad-"))
        .collect();
    assert!(!bad.is_empty(), "损坏的主库必须改名隔离（.bad-*）");

    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"y");
    let (hit, _) = take(url, true).expect("重建后应可正常入库命中");
    assert_eq!(hit.body, &b"y"[..]);
    cleanup(&dir);
}

/// 隔离动作钉子：主库与 -wal / -shm 三个文件必须一起改名隔离（缺一个都可能污染重建后的库）。
#[test]
fn quarantine_renames_db_wal_shm_together() {
    let _guard = tmpdir::dir_guard();
    let dir = tmpdir::fresh_dir("gitport_db_", "quarantine");
    std::fs::create_dir_all(&dir).unwrap();
    for suffix in ["", "-wal", "-shm"] {
        std::fs::write(dir.join(format!("cache.db{suffix}")), b"junk").unwrap();
    }
    super::quarantine(&dir).unwrap();
    for suffix in ["", "-wal", "-shm"] {
        let name = format!("cache.db{suffix}");
        assert!(!dir.join(&name).exists(), "原文件 {name} 应已改名");
        let moved: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| {
                let n = e.file_name().to_string_lossy().into_owned();
                n.starts_with("cache.db.bad-")
                    && if suffix.is_empty() {
                        !n.ends_with("-wal") && !n.ends_with("-shm")
                    } else {
                        n.ends_with(suffix)
                    }
            })
            .collect();
        assert_eq!(moved.len(), 1, "{name} 应改名为 cache.db.bad-<ts>{suffix}");
    }
    cleanup(&dir);
}

/// 分 shelf 容量隔离：githubassets 超限只淘汰自己的最旧条目，不碰 viewscreen。
#[test]
fn eviction_is_isolated_per_shelf() {
    let (dir, _g) = own("shelf-iso");
    store::STORE_CAP_OVERRIDE.store(3_000, Ordering::Relaxed);
    let urls: Vec<String> = (0..3)
        .map(|i| format!("https://github.githubassets.com/assets/i{i}.js"))
        .collect();
    for (i, u) in urls.iter().enumerate() {
        let _ = store::put(u, "github.githubassets.com", 200, &js_hdrs(), &[b'a' + i as u8; 1_000]);
        if i == 0 {
            test_set_ts(u, crate::util::now_ms().saturating_sub(60_000));
        }
    }
    let v = "https://viewscreen.githubusercontent.com/static/a.js";
    let _ = store::put(v, "viewscreen.githubusercontent.com", 200, &js_hdrs(), &[b'v'; 1_000]);
    assert!(take(&urls[0], true).is_none(), "githubassets 最旧应被淘汰");
    assert!(take(&urls[1], true).is_some());
    assert!(take(&urls[2], true).is_some());
    assert!(take(v, true).is_some(), "viewscreen 独立容量域不受 githubassets 淘汰影响");
    assert_eq!(test_shelf_stats("assets/viewscreen").0, 1);
    store::STORE_CAP_OVERRIDE.store(0, Ordering::Relaxed);
    cleanup(&dir);
}

/// 坏条目不自愈删除：meta/blob 响应头损坏时按 miss，行原样保留；后续正常入库覆盖恢复。
#[test]
fn corrupt_headers_row_is_miss_without_delete() {
    let (dir, _g) = own("corrupt-row");
    let url = "https://github.githubassets.com/assets/h.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"h");
    test_exec("UPDATE blob SET headers = X'00FF';");
    assert!(take(url, true).is_none(), "坏响应头按 miss");
    assert_eq!(test_table_counts(), (1, 1), "坏行不得被读路径删除");
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"h2");
    let (hit, _) = take(url, true).expect("重新入库后应恢复命中");
    assert_eq!(hit.body, &b"h2"[..]);
    cleanup(&dir);
}

/// 事件驱动去抖：命中只记内存，最后一次命中安静满 500ms 后写线程自动落库（无需手动 flush）。
#[test]
fn idle_touch_flushes_after_quiet_period() {
    let (dir, _g) = own("idle-touch");
    let url = "https://github.githubassets.com/assets/idle.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"i");
    let past = crate::util::now_ms().saturating_sub(3600 * 1000);
    test_set_ts(url, past);
    assert!(get(url).is_some(), "应命中");
    mark_touch(url);
    std::thread::sleep(std::time::Duration::from_millis(700));
    let after = test_ts(url).expect("meta 行应存在");
    assert!(
        after > past,
        "安静 500ms 后应自动把 meta.ts 刷到现在: past={past} after={after}"
    );
    cleanup(&dir);
}

/// 同 URL 二次入库：就地覆盖 blob 正文与 size，刷新唯一时间戳 ts，行数不翻倍。
#[test]
fn upsert_same_url_replaces_body_and_refreshes_ts() {
    let (dir, _g) = own("upsert");
    let url = "https://github.githubassets.com/assets/u.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"v1").unwrap();
    let old_ts = crate::util::now_ms().saturating_sub(10_000);
    test_set_ts(url, old_ts);

    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"version-2").unwrap();
    assert_eq!(test_table_counts(), (1, 1), "同 URL 只能保留一行");
    assert!(
        test_ts(url).unwrap() > old_ts,
        "重拉应刷新 meta.ts"
    );
    let (hit, _) = take(url, true).expect("覆盖后应命中");
    assert_eq!(hit.body, &b"version-2"[..]);
    cleanup(&dir);
}

/// 正常退出：待刷 TOUCH 必须先落库，再 checkpoint(TRUNCATE) 把 WAL 收成 0 字节；重开后命中看到的是退出前时间戳。
#[test]
fn shutdown_flushes_pending_touch_and_truncates_wal() {
    let (dir, _g) = own("shutdown");
    let url = "https://github.githubassets.com/assets/s.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"s");
    let past = crate::util::now_ms().saturating_sub(3600 * 1000);
    test_set_ts(url, past);
    assert!(get(url).is_some(), "命中");
    mark_touch(url);
    // 不等去抖 500ms，直接正常退出：Shutdown 分支必须先 drain TOUCH 再截断 WAL。
    shutdown();
    let wal_len = std::fs::metadata(dir.join("cache.db-wal"))
        .map(|m| m.len())
        .unwrap_or(0);
    assert_eq!(wal_len, 0, "正常退出后 WAL 应被 TRUNCATE 为 0 字节");

    init_test(&dir);
    let after = test_ts(url).expect("重开后 meta 行应存在");
    assert!(after > past, "退出前应已把待刷 TOUCH 落库: past={past} after={after}");
    let (hit, _) = take(url, true).expect("重开后仍应命中");
    assert_eq!(hit.body, &b"s"[..]);
    cleanup(&dir);
}

/// 容量精确边界：总量正好等于 cap 不淘汰；相同容量再次覆盖入库仍保持一行不误删。
#[test]
fn capacity_exact_boundary_does_not_evict() {
    let (dir, _g) = own("cap-exact");
    let url = "https://github.githubassets.com/assets/e.js";
    let other = "https://github.githubassets.com/assets/f.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), &[b'e'; 1_000]);
    let (n, bytes) = test_shelf_stats("assets/githubassets");
    assert_eq!(n, 1);
    store::STORE_CAP_OVERRIDE.store(bytes, Ordering::Relaxed);
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), &[b'x'; 1_000]);
    let (n, now_bytes) = test_shelf_stats("assets/githubassets");
    assert_eq!(n, 1, "总量正好等于 cap 不应淘汰");
    assert_eq!(now_bytes, bytes, "覆盖成相同大小仍应等于 cap");

    // 换成不同大小时越过 cap 1B，应只淘汰本 shelf。
    let _ = store::put(other, "github.githubassets.com", 200, &js_hdrs(), b"z");
    let (n_after, bytes_after) = test_shelf_stats("assets/githubassets");
    let floor = bytes - bytes / 8;
    assert!(bytes_after <= floor, "越过 cap 后应淘汰到 floor 以内: {bytes_after} > {floor}");
    assert!(n_after <= 1, "容量边界下不能多留");
    store::STORE_CAP_OVERRIDE.store(0, Ordering::Relaxed);
    cleanup(&dir);
}

/// 旧版产物保留：cache_index.json / assets / keep 原样留在 .cache 里，不删不动；tmp 等其它运行态目录同样不碰。
#[test]
fn legacy_artifacts_left_untouched_on_init() {
    let _guard = tmpdir::dir_guard();
    let dir = tmpdir::fresh_dir("gitport_db_", "legacy");
    std::fs::create_dir_all(dir.join("assets/githubassets")).unwrap();
    std::fs::create_dir_all(dir.join("keep")).unwrap();
    std::fs::create_dir_all(dir.join("tmp")).unwrap();
    std::fs::write(dir.join("assets/githubassets/p.js"), b"old-asset").unwrap();
    std::fs::write(dir.join("keep/index.html"), b"old-keep").unwrap();
    std::fs::write(dir.join("cache_index.json"), b"{}").unwrap();
    init_test(&dir);
    assert_eq!(std::fs::read(dir.join("cache_index.json")).unwrap(), b"{}", "旧 JSON 索引应原样保留");
    assert_eq!(std::fs::read(dir.join("assets/githubassets/p.js")).unwrap(), b"old-asset", "旧散文件 assets 应原样保留");
    assert_eq!(std::fs::read(dir.join("keep/index.html")).unwrap(), b"old-keep", "旧散文件 keep 应原样保留");
    assert!(dir.join("tmp").exists(), "tmp 等其它运行态目录不动");
    // 旧产物与新库并存时，新缓存照常写入、读出。
    let url = "https://github.githubassets.com/assets/q.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"q");
    let (hit, _) = take(url, true).expect("新旧并存时应命中新库");
    assert_eq!(hit.body, &b"q"[..]);
    cleanup(&dir);
}

/// 旧 meta 双时间列结构不对应：启动直接删除重建，不迁移旧条目。
#[test]
fn old_meta_schema_is_deleted_and_rebuilt() {
    let _guard = tmpdir::dir_guard();
    let dir = tmpdir::fresh_dir("gitport_db_", "old-schema");
    std::fs::create_dir_all(&dir).unwrap();
    {
        let conn = rusqlite::Connection::open(dir.join("cache.db")).unwrap();
        conn.execute_batch(
            "CREATE TABLE blob (url TEXT PRIMARY KEY, headers BLOB NOT NULL, body BLOB NOT NULL);
             CREATE TABLE meta (url TEXT PRIMARY KEY, shelf TEXT NOT NULL, size INTEGER NOT NULL, created_at INTEGER NOT NULL, accessed_at INTEGER NOT NULL);
             CREATE INDEX idx_meta_shelf_acc ON meta(shelf, accessed_at);
             INSERT INTO meta VALUES ('https://github.githubassets.com/assets/old.js', 'assets/githubassets', 1, 1, 1);",
        )
        .unwrap();
    }
    init_test(&dir);
    assert_eq!(test_table_counts(), (0, 0), "旧结构库应直接清空重建");
    let url = "https://github.githubassets.com/assets/new.js";
    let _ = store::put(url, "github.githubassets.com", 200, &js_hdrs(), b"new");
    assert!(take(url, true).is_some(), "重建后应可正常入库命中");
    assert!(test_ts(url).is_some(), "重建后唯一时间戳列应可读写");
    cleanup(&dir);
}