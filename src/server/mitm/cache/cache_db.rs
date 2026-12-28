//! 单文件 SQLite 缓存库（cache.db）：正文/响应头存 blob 表，URL/夹层/大小/时间戳存 meta 表（分表避免刷新时间戳时重写大 BLOB）。
//! 并发模型：读走单条只读连接（WAL 下读不阻塞写，锁内串行），所有写、删、过期清扫、容量淘汰和时间戳批量刷新都进同一个写线程串行执行。
//! 入库与淘汰在同一事务内完成，容量按 shelf 用 SUM(meta.size) 现算，不再有散文件、JSON 索引和内存台账。

use crate::util::{lock, LogFn};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

/// 数据库文件名（位于缓存根目录 .cache/ 下）。
pub(crate) const DB_FILE: &str = "cache.db";
const LOCK_FILE: &str = "cache.db.lock";

/// 最后一次命中后安静多久（去抖）才批量刷 TOUCH；无命中时写线程阻塞，不周期唤醒。
const TOUCH_FLUSH_MS: u64 = 500;
/// 空闲页达到该数量才做一次增量回收（不是每次删除都做）。
const VACUUM_FREELIST_THRESHOLD: i64 = 256;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS blob (
    url     TEXT PRIMARY KEY,
    headers BLOB NOT NULL,
    body    BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    url         TEXT PRIMARY KEY,
    shelf       TEXT NOT NULL,
    size        INTEGER NOT NULL,
    created_at  INTEGER NOT NULL,
    accessed_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_meta_shelf_acc ON meta(shelf, accessed_at);
";

/// 读到的缓存行：响应头对 + 正文 + 当前 accessed_at（毫秒）。
pub(crate) struct Row {
    pub headers: Vec<Vec<String>>,
    pub body: Vec<u8>,
    pub accessed_at: u64,
}

/// 命中标记脏表：key = URL，value = 最近一次命中时刻（毫秒）。只由写线程批量落库；丢一批只影响淘汰顺序。
static TOUCH: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(|| Mutex::new(HashMap::new()));
/// 最近一次命中时刻（毫秒）；0 = 当前没有待刷新的 TOUCH。只在持有 TOUCH 锁时与脏表一起更新。
static LAST_TOUCH_MS: AtomicU64 = AtomicU64::new(0);

/// 先标记再查询：读路径在 SELECT 之前调用，保证已命中的资产在淘汰前已带最新访问时间。
/// 每次命中只刷新内存与去抖时间点；脏表从空变非空时唤醒写线程，由它在“最后一次命中安静 500ms”后批量落库。
pub(crate) fn mark_touch(url: &str, ts_ms: u64) {
    let wake = {
        let mut g = lock(&TOUCH);
        let was_empty = g.is_empty();
        let e = g.entry(url.to_string()).or_insert(0);
        if ts_ms > *e {
            *e = ts_ms;
        }
        let latest = *e;
        LAST_TOUCH_MS.fetch_max(latest, Ordering::AcqRel);
        was_empty
    };
    if wake {
        if let Some(r) = lock(&RUNTIME).as_ref() {
            let _ = r.tx.send(Cmd::TouchWake);
        }
    }
}

fn drain_touch() -> Vec<(String, u64)> {
    let mut g = lock(&TOUCH);
    let drained: Vec<(String, u64)> = g.drain().collect();
    LAST_TOUCH_MS.store(0, Ordering::Release);
    drained
}

// ---------------------------------------------------------------------------
// 写线程命令
// ---------------------------------------------------------------------------

enum Cmd {
    Store {
        url: String,
        shelf: &'static str,
        headers: Vec<u8>,
        body: Vec<u8>,
        done: SyncSender<Result<(), String>>,
    },
    Delete {
        url: String,
        done: SyncSender<Result<(), String>>,
    },
    /// 脏表从空变非空时的一次唤醒；写线程据此按最后命中时间等待去抖窗口。
    TouchWake,
    SweepKeep {
        cutoff_ms: u64,
        done: SyncSender<Result<u64, String>>,
    },
    Shutdown,
    #[cfg(test)]
    Test(test_support::TestCmd),
}

struct Runtime {
    tx: Sender<Cmd>,
    reader: Arc<Mutex<Connection>>,
    writer: Option<std::thread::JoinHandle<()>>,
    _lock_file: Option<std::fs::File>,
}

static RUNTIME: LazyLock<Mutex<Option<Runtime>>> = LazyLock::new(|| Mutex::new(None));

fn writer_tx() -> Result<Sender<Cmd>, String> {
    lock(&RUNTIME)
        .as_ref()
        .map(|r| r.tx.clone())
        .ok_or_else(|| "缓存库未初始化".to_string())
}

fn wait_reply<T>(rx: Receiver<Result<T, String>>) -> Result<T, String> {
    rx.recv().map_err(|_| "缓存写线程已退出".to_string())?
}

/// 发命令给写线程并等回执：写接口共用的通道样板。
fn send_cmd<T>(make: impl FnOnce(mpsc::SyncSender<Result<T, String>>) -> Cmd) -> Result<T, String> {
    let tx = writer_tx()?;
    let (dtx, drx) = mpsc::sync_channel(1);
    tx.send(make(dtx))
        .map_err(|_| "缓存写线程已退出".to_string())?;
    wait_reply(drx)
}

/// 隔离损坏库并重建空库；失败已记日志，None = 缓存停用。
fn recreate_db(root: &Path, db_path: &Path, log: &LogFn) -> Option<Connection> {
    if let Err(qe) = quarantine(root) {
        (log)(&format!("[缓存] 隔离损坏库失败({qe})"));
        return None;
    }
    match open_configured(db_path, true) {
        Ok(c) => Some(c),
        Err(e) => {
            (log)(&format!("[缓存] 重建 cache.db 失败({e})，缓存停用"));
            None
        }
    }
}

// ---------------------------------------------------------------------------
// 生命周期：启动 / 退出 / 损坏恢复
// ---------------------------------------------------------------------------

/// 启动缓存库：单实例锁 → 打开/校验/必要时重建 → 起写线程与读池。进程生命周期只调用一次（测试重复初始化在 init_test 里先 shutdown）。
pub(crate) fn init(root: &Path, log: LogFn) {
    if let Err(e) = std::fs::create_dir_all(root) {
        (log)(&format!("[缓存] 缓存目录创建失败({e})，缓存停用"));
        return;
    }
    let lock_path = root.join(LOCK_FILE);
    let lock_file = match acquire_lock(&lock_path) {
        Ok(f) => f,
        Err(e) => {
            (log)(&format!("[缓存] cache.db 被占用或无法加锁({e})，缓存停用"));
            return;
        }
    };
    let db_path = root.join(DB_FILE);
    let existed = std::fs::metadata(&db_path)
        .map(|m| m.is_file() && m.len() > 0)
        .unwrap_or(false);
    let mut conn = match open_configured(&db_path, !existed) {
        Ok(c) => c,
        Err(e) => {
            (log)(&format!("[缓存] cache.db 打开失败({e})，准备重建空库"));
            let Some(c) = recreate_db(root, &db_path, &log) else {
                return;
            };
            c
        }
    };
    if existed && !quick_ok(&conn) {
        (log)("[缓存] cache.db 完整性检查失败，准备重建空库");
        drop(conn);
        let Some(c) = recreate_db(root, &db_path, &log) else {
            return;
        };
        conn = c;
    }
    let reader = match open_reader(&db_path) {
        Ok(c) => Arc::new(Mutex::new(c)),
        Err(e) => {
            (log)(&format!("[缓存] 读连接打开失败({e})，缓存停用"));
            return;
        }
    };
    let (tx, rx) = mpsc::channel::<Cmd>();
    let log_w = log.clone();
    let writer = match std::thread::Builder::new()
        .name("cache-db-writer".into())
        .spawn(move || writer_loop(conn, rx, log_w))
    {
        Ok(h) => h,
        Err(e) => {
            (log)(&format!("[缓存] 写线程启动失败({e})，缓存停用"));
            return;
        }
    };
    *lock(&RUNTIME) = Some(Runtime {
        tx,
        reader,
        writer: Some(writer),
        _lock_file: Some(lock_file),
    });
    // 就绪不出声：错误路径都各有日志，安静 = 正常（与代理服务"启动成功不出声"同一惯例）。
}

/// 正常退出：排空写队列 → 刷完 TOUCH → WAL checkpoint(TRUNCATE) → 关闭连接并释放实例锁。
pub(crate) fn shutdown() {
    let rt = { lock(&RUNTIME).take() };
    if let Some(mut rt) = rt {
        let _ = rt.tx.send(Cmd::Shutdown);
        if let Some(h) = rt.writer.take() {
            let _ = h.join();
        }
        // rt 随后析构：写连接已在写线程内关闭，读连接、实例锁文件随之释放。
    }
}

fn acquire_lock(path: &Path) -> std::io::Result<std::fs::File> {
    let f = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)?;
    f.try_lock()?;
    Ok(f)
}

fn open_configured(db_path: &Path, fresh: bool) -> Result<Connection, String> {
    let conn = Connection::open(db_path).map_err(|e| e.to_string())?;
    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(|e| e.to_string())?;
    // auto_vacuum 必须在建表之前对新库设置；已有库不在这里做在线转换。
    if fresh {
        conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")
            .map_err(|e| e.to_string())?;
    }
    let _mode: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA wal_autocheckpoint = 1000;")
        .map_err(|e| e.to_string())?;
    conn.execute_batch(SCHEMA_SQL).map_err(|e| e.to_string())?;
    Ok(conn)
}

fn quick_ok(conn: &Connection) -> bool {
    conn.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
        .map(|s| s == "ok")
        .unwrap_or(false)
}

/// 损坏库隔离：主库与 -wal / -shm 一起改名，绝不只处理主文件。
fn quarantine(root: &Path) -> Result<(), String> {
    let ts = crate::util::now_ms();
    for suffix in ["", "-wal", "-shm"] {
        let src = root.join(format!("{DB_FILE}{suffix}"));
        if !src.exists() {
            continue;
        }
        let dst = root.join(format!("{DB_FILE}.bad-{ts}{suffix}"));
        if std::fs::rename(&src, &dst).is_err() && src.exists() {
            std::fs::remove_file(&src).map_err(|e| format!("{}: {e}", src.display()))?;
        }
    }
    Ok(())
}

/// 旧版散文件缓存与 JSON 索引（assets/、keep/、cache_index.json）不读也不迁移，原样留在 .cache 里由用户自行处理。
// ---------------------------------------------------------------------------
// 读连接
// ---------------------------------------------------------------------------

/// 只读连接：WAL 下读不阻塞写；本库只有一条索引 JOIN 查询，单连接锁内串行足够。
fn open_reader(db_path: &Path) -> Result<Connection, String> {
    let c = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| e.to_string())?;
    c.busy_timeout(Duration::from_millis(5000))
        .map_err(|e| e.to_string())?;
    c.execute_batch("PRAGMA query_only = ON;")
        .map_err(|e| e.to_string())?;
    Ok(c)
}

// ---------------------------------------------------------------------------
// 对外读 / 写接口
// ---------------------------------------------------------------------------

/// 读一条缓存：JOIN 查询 blob+meta；响应头损坏视为坏条目并自愈删除；任何错误都按 miss（None）。
pub(crate) fn get(url: &str) -> Option<Row> {
    let reader = { lock(&RUNTIME).as_ref().map(|r| r.reader.clone())? };
    let conn = reader.lock().unwrap_or_else(|p| p.into_inner());
    let res = (|| -> rusqlite::Result<_> {
        let mut st = conn.prepare_cached(
            "SELECT b.headers, b.body, m.accessed_at \
             FROM meta m JOIN blob b ON b.url = m.url WHERE m.url = ?1",
        )?;
        st.query_row(params![url], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .optional()
    })();
    match res {
        Ok(Some((hbytes, body, ts))) => match serde_json::from_slice::<Vec<Vec<String>>>(&hbytes) {
            Ok(headers) => Some(Row {
                headers,
                body,
                accessed_at: ts.max(0) as u64,
            }),
            Err(_) => {
                drop(conn);
                // 坏头行清库：尽力而为，失败下轮命中再清。
                let _ = delete(url);
                None
            }
        },
        Ok(None) => None,
        Err(_) => None,
    }
}

/// 入库（阻塞等写线程回执）：写线程在一个事务内完成 upsert + 刷 TOUCH + 本 shelf 超限淘汰。
pub(crate) fn store(
    url: &str,
    shelf: &'static str,
    headers_json: Vec<u8>,
    body: Vec<u8>,
) -> Result<(), String> {
    send_cmd(|done| Cmd::Store {
        url: url.to_string(),
        shelf,
        headers: headers_json,
        body,
        done,
    })
}

/// 删除一条（两张表同事务删）；失败返回 Err 交调用方记日志。
pub(crate) fn delete(url: &str) -> Result<(), String> {
    send_cmd(|done| Cmd::Delete {
        url: url.to_string(),
        done,
    })
}

/// 清扫 keep 夹层中 created_at 早于 cutoff 的条目。
pub(crate) fn sweep_keep(cutoff_ms: u64) -> Result<u64, String> {
    send_cmd(|done| Cmd::SweepKeep { cutoff_ms, done })
}

// ---------------------------------------------------------------------------
// 写线程实现
// ---------------------------------------------------------------------------

fn writer_loop(mut conn: Connection, rx: Receiver<Cmd>, log: LogFn) {
    loop {
        // 事件驱动等待：空闲直接阻塞；有待刷 TOUCH 时按“最后一次命中后安静 TOUCH_FLUSH_MS”去抖。
        let cmd = loop {
            let last = LAST_TOUCH_MS.load(Ordering::Acquire);
            if last == 0 {
                match rx.recv() {
                    Ok(c) => break Some(c),
                    Err(_) => break None,
                }
            }
            let elapsed = crate::util::now_ms().saturating_sub(last);
            if elapsed >= TOUCH_FLUSH_MS {
                if let Err(e) = do_flush_touch(&mut conn) {
                    (log)(&format!("[缓存] 访问时间批量刷新失败({e})"));
                }
                continue;
            }
            let wait = Duration::from_millis(TOUCH_FLUSH_MS - elapsed);
            match rx.recv_timeout(wait) {
                Ok(c) => break Some(c),
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break None,
            }
        };
        let Some(cmd) = cmd else {
            let _ = do_flush_touch(&mut conn);
            let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
            break;
        };
        match cmd {
            Cmd::Store {
                url,
                shelf,
                headers,
                body,
                done,
            } => {
                let res = do_store(&mut conn, &url, shelf, &headers, &body, &log);
                let _ = done.send(res);
            }
            Cmd::Delete { url, done } => {
                let res = do_delete(&mut conn, &url);
                let _ = done.send(res);
            }
            Cmd::TouchWake => {}
            Cmd::SweepKeep { cutoff_ms, done } => {
                let res = do_sweep_keep(&mut conn, cutoff_ms);
                let _ = done.send(res);
            }
            Cmd::Shutdown => {
                let _ = do_flush_touch(&mut conn);
                let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                break;
            }
            #[cfg(test)]
            Cmd::Test(cmd) => test_support::handle(&mut conn, cmd),
        }
    }
}

fn apply_touches(tx: &rusqlite::Transaction, touches: &[(String, u64)]) -> rusqlite::Result<()> {
    let mut st = tx.prepare_cached(
        "UPDATE meta SET accessed_at = ?1 WHERE url = ?2 AND accessed_at < ?1",
    )?;
    for (u, ts) in touches {
        st.execute(params![*ts as i64, u])?;
    }
    Ok(())
}

fn do_flush_touch(conn: &mut Connection) -> Result<u64, String> {
    let touches = drain_touch();
    if touches.is_empty() {
        return Ok(0);
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    apply_touches(&tx, &touches).map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(touches.len() as u64)
}

fn do_store(
    conn: &mut Connection,
    url: &str,
    shelf: &'static str,
    headers: &[u8],
    body: &[u8],
    log: &LogFn,
) -> Result<(), String> {
    let size = (headers.len() + body.len()) as i64;
    let now = crate::util::now_ms() as i64;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    let blob_updated = tx
        .prepare_cached("UPDATE blob SET headers = ?2, body = ?3 WHERE url = ?1")
        .map_err(|e| e.to_string())?
        .execute(params![url, headers, body])
        .map_err(|e| e.to_string())?;
    if blob_updated == 0 {
        tx.prepare_cached("INSERT INTO blob (url, headers, body) VALUES (?1, ?2, ?3)")
            .map_err(|e| e.to_string())?
            .execute(params![url, headers, body])
            .map_err(|e| e.to_string())?;
    }
    let meta_updated = tx
        .prepare_cached("UPDATE meta SET shelf = ?2, size = ?3, accessed_at = ?4 WHERE url = ?1")
        .map_err(|e| e.to_string())?
        .execute(params![url, shelf, size, now])
        .map_err(|e| e.to_string())?;
    if meta_updated == 0 {
        // 只插新行时才写 created_at；已有行更新保持原 created_at 不变。
        tx.prepare_cached(
            "INSERT INTO meta (url, shelf, size, created_at, accessed_at) VALUES (?1, ?2, ?3, ?4, ?4)",
        )
        .map_err(|e| e.to_string())?
        .execute(params![url, shelf, size, now])
        .map_err(|e| e.to_string())?;
    }
    // 淘汰前先把命中脏表刷进本事务：刚被访问过的热资产按最新时间参与 LRU。
    let touches = drain_touch();
    if !touches.is_empty() {
        apply_touches(&tx, &touches).map_err(|e| e.to_string())?;
    }
    if let Some(cap) = super::store::shelf_cap(shelf) {
        let total: i64 = tx
            .prepare_cached("SELECT COALESCE(SUM(size), 0) FROM meta WHERE shelf = ?1")
            .map_err(|e| e.to_string())?
            .query_row(params![shelf], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let total = total.max(0) as u64;
        if total > cap {
            // 目标：最旧优先删到 floor 以下。窗口和 - 本行 size = 本行之前的累计，
            // 小于需删字节数的行正是原逐行循环会删的那批（次序键 url 兜底稳定）。
            let floor = cap.saturating_sub(cap / 8);
            let need = total - floor;
            tx.prepare_cached(
                "DELETE FROM meta WHERE url IN ( \
                 SELECT url FROM ( \
                 SELECT url, size, SUM(size) OVER (ORDER BY accessed_at ASC, url ASC) AS run \
                 FROM meta WHERE shelf = ?1) WHERE run - size < ?2)",
            )
            .map_err(|e| e.to_string())?
            .execute(params![shelf, need as i64])
            .map_err(|e| e.to_string())?;
            let removed_n = tx.changes();
            tx.prepare_cached("DELETE FROM blob WHERE url NOT IN (SELECT url FROM meta)")
                .map_err(|e| e.to_string())?
                .execute([])
                .map_err(|e| e.to_string())?;
            let after: i64 = tx
                .prepare_cached("SELECT COALESCE(SUM(size), 0) FROM meta WHERE shelf = ?1")
                .map_err(|e| e.to_string())?
                .query_row(params![shelf], |r| r.get(0))
                .map_err(|e| e.to_string())?;
            (log)(&format!(
                "[缓存] 淘汰 shelf={shelf} 前={total}B 目标≤{floor}B 删除={removed_n}个/{}B 后={}",
                total - after.max(0) as u64,
                after.max(0) as u64
            ));
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    maybe_incremental_vacuum(conn);
    Ok(())
}

fn do_delete(conn: &mut Connection, url: &str) -> Result<(), String> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    tx.prepare_cached("DELETE FROM meta WHERE url = ?1")
        .map_err(|e| e.to_string())?
        .execute(params![url])
        .map_err(|e| e.to_string())?;
    tx.prepare_cached("DELETE FROM blob WHERE url = ?1")
        .map_err(|e| e.to_string())?
        .execute(params![url])
        .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    maybe_incremental_vacuum(conn);
    Ok(())
}

fn do_sweep_keep(conn: &mut Connection, cutoff_ms: u64) -> Result<u64, String> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    // 先删 blob：删除条件是 meta 的子查询，meta 先删会让子查询变空。
    tx.prepare_cached(
        "DELETE FROM blob WHERE url IN (SELECT url FROM meta WHERE shelf = 'keep' AND created_at < ?1)",
    )
    .map_err(|e| e.to_string())?
    .execute(params![cutoff_ms as i64])
    .map_err(|e| e.to_string())?;
    let n = tx
        .prepare_cached(
            "DELETE FROM meta WHERE url IN (SELECT url FROM meta WHERE shelf = 'keep' AND created_at < ?1)",
        )
        .map_err(|e| e.to_string())?
        .execute(params![cutoff_ms as i64])
        .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    if n > 0 {
        maybe_incremental_vacuum(conn);
    }
    Ok(n as u64)
}

fn maybe_incremental_vacuum(conn: &Connection) {
    if let Ok(free) = conn
        .prepare_cached("PRAGMA freelist_count")
        .and_then(|mut st| st.query_row([], |r| r.get::<_, i64>(0)))
    {
        if free >= VACUUM_FREELIST_THRESHOLD {
            let _ = conn.execute_batch("PRAGMA incremental_vacuum(256);");
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/db.rs"]
mod db_tests;