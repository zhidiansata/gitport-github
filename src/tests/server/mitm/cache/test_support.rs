//! 缓存库测试专用支持：写线程测试命令分发、时间戳拨动、SQL 注入、只读查询统计。
//! 放在 tests 目录，生产文件只保留一个 `#[cfg(test)] mod test_support;` 挂载声明。

use super::*;

pub(crate) enum TestCmd {
    FlushTouch {
        done: Option<SyncSender<Result<u64, String>>>,
    },
    Set {
        url: String,
        accessed_at: Option<u64>,
        created_at: Option<u64>,
        done: SyncSender<Result<(), String>>,
    },
    Exec {
        sql: String,
        done: SyncSender<Result<(), String>>,
    },
}

fn do_test_set(
    conn: &mut Connection,
    url: &str,
    accessed_at: Option<u64>,
    created_at: Option<u64>,
) -> Result<(), String> {
    if let Some(v) = accessed_at {
        conn.execute(
            "UPDATE meta SET accessed_at = ?1 WHERE url = ?2",
            params![v as i64, url],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(v) = created_at {
        conn.execute(
            "UPDATE meta SET created_at = ?1 WHERE url = ?2",
            params![v as i64, url],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub(crate) fn handle(conn: &mut Connection, cmd: TestCmd) {
    match cmd {
        TestCmd::FlushTouch { done } => {
            let res = do_flush_touch(conn);
            if let Some(d) = done {
                let _ = d.send(res);
            }
        }
        TestCmd::Set {
            url,
            accessed_at,
            created_at,
            done,
        } => {
            let _ = done.send(do_test_set(conn, &url, accessed_at, created_at));
        }
        TestCmd::Exec { sql, done } => {
            let _ = done.send(conn.execute_batch(&sql).map_err(|e| e.to_string()));
        }
    }
}

pub(crate) fn init_test(root: &Path) {
    shutdown();
    init(root, Arc::new(|_| {}));
}

fn test_cmd<T>(build: impl FnOnce(SyncSender<Result<T, String>>) -> Cmd) -> Result<T, String> {
    let tx = writer_tx()?;
    let (dtx, drx) = mpsc::sync_channel(1);
    tx.send(build(dtx))
        .map_err(|_| "缓存写线程已退出".to_string())?;
    wait_reply(drx)
}

pub(crate) fn test_set_accessed(url: &str, ts: u64) {
    let _ = test_cmd(|done| Cmd::Test(TestCmd::Set {
        url: url.to_string(),
        accessed_at: Some(ts),
        created_at: None,
        done,
    }));
}

pub(crate) fn test_set_created(url: &str, ts: u64) {
    let _ = test_cmd(|done| Cmd::Test(TestCmd::Set {
        url: url.to_string(),
        accessed_at: None,
        created_at: Some(ts),
        done,
    }));
}

pub(crate) fn test_exec(sql: &str) {
    let _ = test_cmd(|done| Cmd::Test(TestCmd::Exec {
        sql: sql.to_string(),
        done,
    }));
}

pub(crate) fn flush_touch_now() {
    let _ = test_cmd(|done| Cmd::Test(TestCmd::FlushTouch { done: Some(done) }));
}

pub(crate) fn test_accessed_at(url: &str) -> Option<u64> {
    let reader = { lock(&RUNTIME).as_ref().map(|r| r.reader.clone())? };
    let conn = reader.lock().unwrap_or_else(|p| p.into_inner());
    conn.query_row(
        "SELECT accessed_at FROM meta WHERE url = ?1",
        params![url],
        |r| r.get::<_, i64>(0),
    )
    .optional()
    .ok()
    .flatten()
    .map(|v| v.max(0) as u64)
}

/// 读取某条 meta 的 created_at；测试校验重新入库不改入库时间。
pub(crate) fn test_created_at(url: &str) -> Option<u64> {
    let reader = { lock(&RUNTIME).as_ref().map(|r| r.reader.clone())? };
    let conn = reader.lock().unwrap_or_else(|p| p.into_inner());
    conn.query_row(
        "SELECT created_at FROM meta WHERE url = ?1",
        params![url],
        |r| r.get::<_, i64>(0),
    )
    .optional()
    .ok()
    .flatten()
    .map(|v| v.max(0) as u64)
}

/// 返回某 shelf 的 (行数, size 总和)；测试校验容量与两表一致性用。
pub(crate) fn test_shelf_stats(shelf: &str) -> (i64, u64) {
    let Some(reader) = ({ lock(&RUNTIME).as_ref().map(|r| r.reader.clone()) }) else {
        return (0, 0);
    };
    let conn = reader.lock().unwrap_or_else(|p| p.into_inner());
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM meta WHERE shelf = ?1",
            params![shelf],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let bytes: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(size), 0) FROM meta WHERE shelf = ?1",
            params![shelf],
            |r| r.get(0),
        )
        .unwrap_or(0);
    (n, bytes.max(0) as u64)
}

/// 两表行数：(meta 行数, blob 行数)，必须恒相等。
pub(crate) fn test_table_counts() -> (i64, i64) {
    let Some(reader) = ({ lock(&RUNTIME).as_ref().map(|r| r.reader.clone()) }) else {
        return (0, 0);
    };
    let conn = reader.lock().unwrap_or_else(|p| p.into_inner());
    let m: i64 = conn
        .query_row("SELECT COUNT(*) FROM meta", [], |r| r.get(0))
        .unwrap_or(0);
    let b: i64 = conn
        .query_row("SELECT COUNT(*) FROM blob", [], |r| r.get(0))
        .unwrap_or(0);
    (m, b)
}