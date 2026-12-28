//! 单文件 SQLite 缓存库（cache.db）：正文/响应头存 blob 表，URL/夹层/大小/时间戳存 meta 表（分表避免刷新时间戳时重写大 BLOB）。
//! 并发模型：读走单条只读连接（WAL 下读不阻塞写，锁内串行），所有写、容量淘汰和时间戳批量刷新都进同一个写线程串行执行。
//! 入库与淘汰在同一事务内完成，容量按 shelf 用 SUM(meta.size) 现算，不再有散文件、JSON 索引和内存台账。
//! 表结构 WITHOUT ROWID（url 单份存储，读写少一跳 B-tree）+ 8192 页（大 blob 页开销减半），页大小在 open_configured 建 WAL 前声明。

use crate::util::{lock, LogFn};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

/// 数据库文件名（位于缓存根目录 .cache/ 下）。
pub(crate) const DB_FILE: &str = "cache.db";
const LOCK_FILE: &str = "cache.db.lock";

/// 最后一次命中后安静多久（去抖）才批量刷 TOUCH；无命中时写线程阻塞，不周期唤醒。
const TOUCH_FLUSH_MS: u64 = 500;

const SCHEMA_VERSION: i64 = 1;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS blob (
    url     TEXT PRIMARY KEY,
    headers BLOB NOT NULL,
    body    BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS meta (
    url   TEXT PRIMARY KEY,
    shelf TEXT NOT NULL,
    size  INTEGER NOT NULL,
    ts    INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_meta_shelf_ts ON meta(shelf, ts);
PRAGMA user_version = 1;
";

/// 读到的缓存行：响应头对 + 正文 + meta 时间戳（毫秒）。
pub(crate) struct Row {
    pub headers: Vec<Vec<String>>,
    pub body: Vec<u8>,
    pub ts: u64,
}

/// 命中任务表从空变非空时唤醒写线程（任务表本体在 mod.rs）。
pub(crate) fn wake_touch_writer() {
    if let Some(r) = lock(&RUNTIME).as_ref() {
        let _ = r.tx.send(Cmd::TouchWake);
    }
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
        cap: Option<u64>,
        done: SyncSender<Result<(), String>>,
    },
    /// 脏表从空变非空时的一次唤醒；写线程据此按最后命中时间等待去抖窗口。
    TouchWake,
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
    match open_configured(db_path).and_then(|c| apply_schema(&c).map(|()| c)) {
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
    let mut conn = match open_configured(&db_path) {
        Ok(c) => c,
        Err(e) => {
            (log)(&format!("[缓存] cache.db 打开失败({e})，准备重建空库"));
            let Some(c) = recreate_db(root, &db_path, &log) else {
                return;
            };
            c
        }
    };
    if existed && !schema_current(&conn) {
        drop(conn);
        if let Err(e) = remove_db_files(root) {
            (log)(&format!("[缓存] 删除旧结构 cache.db 失败({e})，缓存停用"));
            return;
        }
        conn = match open_configured(&db_path) {
            Ok(c) => c,
            Err(e) => {
                (log)(&format!("[缓存] 重建 cache.db 失败({e})，缓存停用"));
                return;
            }
        };
    }
    if let Err(e) = apply_schema(&conn) {
        (log)(&format!("[缓存] cache.db 建表失败({e})，缓存停用"));
        return;
    }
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

fn open_configured(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open(db_path).map_err(|e| e.to_string())?;
    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(|e| e.to_string())?;
    // 页大小只对空库生效，且 WAL 开启后拒改——必须在建 WAL 前声明；旧库由使用方删除重建。
    conn.execute_batch("PRAGMA page_size = 8192;")
        .map_err(|e| e.to_string())?;
    let _mode: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA wal_autocheckpoint = 1000;")
        .map_err(|e| e.to_string())?;
    Ok(conn)
}

fn apply_schema(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(SCHEMA_SQL).map_err(|e| e.to_string())
}

fn schema_current(conn: &Connection) -> bool {
    conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
        .map(|v| v == SCHEMA_VERSION)
        .unwrap_or(false)
}

fn remove_db_files(root: &Path) -> Result<(), String> {
    for suffix in ["", "-wal", "-shm"] {
        let p = root.join(format!("{DB_FILE}{suffix}"));
        if p.exists() {
            std::fs::remove_file(&p).map_err(|e| format!("{}: {e}", p.display()))?;
        }
    }
    Ok(())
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

/// 读一条缓存：JOIN 查询 blob+meta；响应头损坏按未命中处理（不删行）；任何错误都按 miss（None）。
pub(crate) fn get(url: &str) -> Option<Row> {
    let reader = { lock(&RUNTIME).as_ref().map(|r| r.reader.clone())? };
    let conn = reader.lock().unwrap_or_else(|p| p.into_inner());
    let res = (|| -> rusqlite::Result<_> {
        let mut st = conn.prepare_cached(
            "SELECT b.headers, b.body, m.ts \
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
        Ok(Some((hbytes, body, ts))) => {
            serde_json::from_slice::<Vec<Vec<String>>>(&hbytes)
                .ok()
                .map(|headers| Row {
                    headers,
                    body,
                    ts: ts.max(0) as u64,
                })
        }
        Ok(None) => None,
        Err(_) => None,
    }
}

/// 入库（阻塞等写线程回执）：写线程在一个事务内完成 upsert + 刷 TOUCH + 本 shelf 超限淘汰（cap=None 不限容量）。
pub(crate) fn store(
    url: &str,
    shelf: &'static str,
    headers_json: Vec<u8>,
    body: Vec<u8>,
    cap: Option<u64>,
) -> Result<(), String> {
    send_cmd(|done| Cmd::Store {
        url: url.to_string(),
        shelf,
        headers: headers_json,
        body,
        cap,
        done,
    })
}

// ---------------------------------------------------------------------------
// 写线程实现
// ---------------------------------------------------------------------------

fn writer_loop(mut conn: Connection, rx: Receiver<Cmd>, log: LogFn) {
    loop {
        // 事件驱动等待：空闲直接阻塞；有待刷 TOUCH 时按“最后一次命中后安静 TOUCH_FLUSH_MS”去抖。
        let cmd = loop {
            let last = super::last_touch_ms();
            if last == 0 {
                match rx.recv() {
                    Ok(c) => break Some(c),
                    Err(_) => break None,
                }
            }
            let elapsed = crate::util::now_ms().saturating_sub(last);
            if elapsed >= TOUCH_FLUSH_MS {
                if let Err(e) = do_flush_touch(&mut conn) {
                    (log)(&format!("[缓存] 时间戳批量刷新失败({e})"));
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
                cap,
                done,
            } => {
                let res = do_store(&mut conn, &url, shelf, &headers, &body, cap, &log);
                let _ = done.send(res);
            }
            Cmd::TouchWake => {}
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

fn apply_touches(tx: &rusqlite::Transaction, urls: &[String], ts: u64) -> rusqlite::Result<()> {
    let mut st = tx.prepare_cached(
        "UPDATE meta SET ts = ?1 WHERE url = ?2 AND ts < ?1",
    )?;
    for u in urls {
        st.execute(params![ts as i64, u])?;
    }
    Ok(())
}

fn do_flush_touch(conn: &mut Connection) -> Result<u64, String> {
    let Some((urls, ts)) = super::drain_touch_tasks() else {
        return Ok(0);
    };
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| e.to_string())?;
    apply_touches(&tx, &urls, ts).map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(urls.len() as u64)
}

fn do_store(
    conn: &mut Connection,
    url: &str,
    shelf: &'static str,
    headers: &[u8],
    body: &[u8],
    cap: Option<u64>,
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
        .prepare_cached("UPDATE meta SET shelf = ?2, size = ?3, ts = ?4 WHERE url = ?1")
        .map_err(|e| e.to_string())?
        .execute(params![url, shelf, size, now])
        .map_err(|e| e.to_string())?;
    if meta_updated == 0 {
        tx.prepare_cached("INSERT INTO meta (url, shelf, size, ts) VALUES (?1, ?2, ?3, ?4)")
            .map_err(|e| e.to_string())?
            .execute(params![url, shelf, size, now])
            .map_err(|e| e.to_string())?;
    }
    // 淘汰前先把命中任务表刷进本事务：刚被访问过的热资产按最新时间参与 LRU。
    if let Some((urls, ts)) = super::drain_touch_tasks() {
        apply_touches(&tx, &urls, ts).map_err(|e| e.to_string())?;
    }
    if let Some(cap) = cap {
        let total: i64 = tx
            .prepare_cached("SELECT COALESCE(SUM(size), 0) FROM meta WHERE shelf = ?1")
            .map_err(|e| e.to_string())?
            .query_row(params![shelf], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let total = total.max(0) as u64;
        if total > cap {
            let floor = cap.saturating_sub(cap / 8);
            let mut remaining = total;
            let mut removed_n = 0u64;
            while remaining > floor {
                let oldest: Option<(String, i64)> = tx
                    .prepare_cached(
                        "SELECT url, size FROM meta WHERE shelf = ?1 \
                         ORDER BY ts ASC, url ASC LIMIT 1",
                    )
                    .map_err(|e| e.to_string())?
                    .query_row(params![shelf], |r| Ok((r.get(0)?, r.get(1)?)))
                    .optional()
                    .map_err(|e| e.to_string())?;
                let Some((victim, vsize)) = oldest else {
                    break;
                };
                tx.prepare_cached("DELETE FROM meta WHERE url = ?1")
                    .map_err(|e| e.to_string())?
                    .execute(params![victim])
                    .map_err(|e| e.to_string())?;
                tx.prepare_cached("DELETE FROM blob WHERE url = ?1")
                    .map_err(|e| e.to_string())?
                    .execute(params![victim])
                    .map_err(|e| e.to_string())?;
                removed_n += 1;
                remaining = remaining.saturating_sub(vsize.max(0) as u64);
            }
            (log)(&format!(
                "[缓存] 淘汰 shelf={shelf} 前={total}B 目标≤{floor}B 删除={removed_n}个/{}B 后={remaining}",
                total.saturating_sub(remaining)
            ));
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/db.rs"]
mod db_tests;