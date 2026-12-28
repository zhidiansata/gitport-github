//! 资产磁盘缓存与交付监测：按 URL 哈希读写单文件，浏览器未收到才落盘。

use super::switchboard;
use super::upstream::{BoxBody, Incoming};
use crate::util::{lock, LogFn};
use bytes::Bytes;
use futures_util::Stream;
use http_body_util::StreamBody;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot, watch};

/// 缓存文件目录名（位于 .cache 下）。
const CACHE_SUBDIR: &str = "cache";
/// 响应体分块大小。
const CHUNK_BYTES: usize = 32 * 1024;
/// 交付通道容量（块数）。
const DELIVERY_CHANNEL_CAP: usize = 8;

static CACHE_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
type PullOk = (u16, Vec<Vec<String>>, Bytes);
type PullState = Option<Result<PullOk, String>>;
static INFLIGHT: Mutex<Option<HashMap<String, Arc<SharedFetch>>>> = Mutex::new(None);

struct SharedFetch {
    rx: watch::Receiver<PullState>,
    waiters: AtomicUsize,
    failed: AtomicBool,
    persisted: AtomicBool,
}

fn join_or_start(url: &str) -> (Arc<SharedFetch>, Option<watch::Sender<PullState>>) {
    let mut guard = lock(&INFLIGHT);
    let map = guard.get_or_insert_with(HashMap::new);
    if let Some(entry) = map.get(url) {
        entry.waiters.fetch_add(1, Ordering::SeqCst);
        return (entry.clone(), None);
    }
    let (tx, rx) = watch::channel(None);
    let entry = Arc::new(SharedFetch {
        rx,
        waiters: AtomicUsize::new(1),
        failed: AtomicBool::new(false),
        persisted: AtomicBool::new(false),
    });
    map.insert(url.to_string(), entry.clone());
    (entry, Some(tx))
}

fn remove_entry(url: &str, entry: &Arc<SharedFetch>) {
    let mut guard = lock(&INFLIGHT);
    if let Some(map) = guard.as_mut() {
        if map.get(url).is_some_and(|e| Arc::ptr_eq(e, entry)) {
            map.remove(url);
        }
    }
}

fn maybe_remove(url: &str, entry: &Arc<SharedFetch>) {
    if entry.rx.borrow().is_none() {
        return;
    }
    let mut guard = lock(&INFLIGHT);
    if entry.waiters.load(Ordering::SeqCst) != 0 {
        return;
    }
    if let Some(map) = guard.as_mut() {
        if map.get(url).is_some_and(|e| Arc::ptr_eq(e, entry)) {
            map.remove(url);
        }
    }
}

async fn wait_result(mut rx: watch::Receiver<PullState>) -> Result<PullOk, String> {
    let value = rx
        .wait_for(|state| state.is_some())
        .await
        .map_err(|_| "拉取任务异常退出".to_string())?;
    value
        .as_ref()
        .cloned()
        .ok_or_else(|| "拉取任务异常退出".to_string())?
}

fn complete_pull(
    url: &str,
    entry: &Arc<SharedFetch>,
    tx: watch::Sender<PullState>,
    result: Result<PullOk, String>,
    log: &LogFn,
) {
    match result {
        Ok(asset) => {
            tx.send_replace(Some(Ok(asset.clone())));
            if entry.failed.load(Ordering::SeqCst) {
                persist_once(url, entry, &asset, log);
            }
            maybe_remove(url, entry);
        }
        Err(e) => {
            tx.send_replace(Some(Err(e)));
            remove_entry(url, entry);
        }
    }
}

struct Waiter {
    url: String,
    entry: Arc<SharedFetch>,
    log: LogFn,
    asset: Option<PullOk>,
    settled: bool,
}

impl Waiter {
    fn new(url: String, entry: Arc<SharedFetch>, log: LogFn) -> Self {
        Self {
            url,
            entry,
            log,
            asset: None,
            settled: false,
        }
    }

    fn set_asset(&mut self, asset: &PullOk) {
        self.asset = Some(asset.clone());
    }

    fn settle(&self, ok: bool) {
        if !ok {
            self.entry.failed.store(true, Ordering::SeqCst);
            if let Some(asset) = &self.asset {
                persist_once(&self.url, &self.entry, asset, &self.log);
            }
        }
        self.entry.waiters.fetch_sub(1, Ordering::SeqCst);
        maybe_remove(&self.url, &self.entry);
    }

    fn finish(mut self, ok: bool) {
        self.settled = true;
        self.settle(ok);
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        if !self.settled {
            self.settle(false);
        }
    }
}

/// 缓存门准入：GET、不带 Range、不带 no-cache（强刷必须绕过缓存）。
pub(in crate::server::mitm) fn gate_open(method: &http::Method, headers: &http::HeaderMap) -> bool {
    method == http::Method::GET
        && !headers.contains_key("range")
        && !headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .map(|c| c.to_ascii_lowercase().contains("no-cache"))
            .unwrap_or(false)
}

/// 启动缓存：只创建 `.cache/cache/` 目录。
pub(crate) fn init(root: PathBuf, log: LogFn) {
    let dir = root.join(CACHE_SUBDIR);
    if let Err(e) = std::fs::create_dir_all(&dir) {
        (log)(&format!("[缓存] 缓存目录创建失败({e})，缓存停用"));
        *lock(&CACHE_DIR) = None;
        return;
    }
    *lock(&CACHE_DIR) = Some(dir);
}

/// 正常退出：无后台线程/句柄需要清理。
pub(crate) fn shutdown() {}

fn cache_dir() -> Option<PathBuf> {
    lock(&CACHE_DIR).clone()
}

/// 缓存条目：状态码 + 响应头快照 + 正文。
#[derive(Clone)]
pub(crate) struct Cached {
    pub(crate) status: u16,
    pub(crate) hdrs: Vec<Vec<String>>,
    pub(crate) body: Bytes,
}

/// 返回给总机的读入口：命中走磁盘文件交付；未命中调 fetch 拉取并监测交付。
pub(in crate::server::mitm) async fn handle(
    ctx: &switchboard::Ctx<'_>,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>> {
    let switchboard::Ctx { log, req, host, path, .. } = *ctx;
    let url = format!("https://{host}{path}");
    if let Some(dir) = cache_dir() {
        if let Some(cached) = lookup_in(&dir, &url) {
            return Ok((serve_hit(cached, dir, url), "store"));
        }
    }
    serve_miss(log, req, host, path, url).await
}


/// 响应体流：完整取走标记成功，提前 drop 标记失败。
struct DeliveryStream {
    rx: mpsc::Receiver<Bytes>,
    done_tx: Option<oneshot::Sender<bool>>,
}

impl DeliveryStream {
    fn new(rx: mpsc::Receiver<Bytes>, done_tx: oneshot::Sender<bool>) -> Self {
        Self {
            rx,
            done_tx: Some(done_tx),
        }
    }

    fn mark_done(&mut self) {
        if let Some(tx) = self.done_tx.take() {
            let _ = tx.send(true);
        }
    }
}

impl Drop for DeliveryStream {
    fn drop(&mut self) {
        if let Some(tx) = self.done_tx.take() {
            let _ = tx.send(false);
        }
    }
}

impl Stream for DeliveryStream {
    type Item = Result<hyper::body::Frame<Bytes>, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match Pin::new(&mut this.rx).poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk)))),
            Poll::Ready(None) => {
                this.mark_done();
                Poll::Ready(None)
            }
        }
    }
}

fn stream_response(
    status: u16,
    hdrs: &[Vec<String>],
    rx: mpsc::Receiver<Bytes>,
    done_tx: oneshot::Sender<bool>,
) -> axum::response::Response<BoxBody> {
    let mut resp = response_from_strings(status, hdrs, Bytes::new());
    let body = StreamBody::new(DeliveryStream::new(rx, done_tx));
    *resp.body_mut() = BoxBody::new(body);
    resp
}

/// 命中磁盘后分块交付，完整交付才删文件。
fn serve_hit(cached: Cached, dir: PathBuf, url: String) -> axum::response::Response<BoxBody> {
    let (tx, rx) = mpsc::channel::<Bytes>(DELIVERY_CHANNEL_CAP);
    let (done_tx, done_rx) = oneshot::channel::<bool>();
    let resp = stream_response(cached.status, &cached.hdrs, rx, done_tx);
    tokio::spawn(async move {
        let mut ok = true;
        let mut off = 0usize;
        let body = cached.body;
        while off < body.len() {
            let end = (off + CHUNK_BYTES).min(body.len());
            if tx.send(body.slice(off..end)).await.is_err() {
                ok = false;
                break;
            }
            off = end;
        }
        drop(tx);
        if ok {
            ok = matches!(done_rx.await, Ok(true));
        }
        if ok {
            remove_in(&dir, &url);
        }
    });
    resp
}

/// 未命中时共享拉取资产并交付，浏览器已关则落盘。
async fn serve_miss(
    log: &LogFn,
    req: &hyper::Request<Incoming>,
    host: &str,
    path: &str,
    url: String,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>> {
    let referer = req
        .headers()
        .get("referer")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let (entry, leader_tx) = join_or_start(&url);
    let mut waiter = Waiter::new(url.clone(), entry.clone(), log.clone());
    if let Some(tx) = leader_tx {
        let host_s = host.to_string();
        let url_task = url.clone();
        let log_task = log.clone();
        let entry_task = entry.clone();
        tokio::spawn(async move {
            let pulled = pull_asset(&host_s, &url_task, referer.as_deref(), &log_task).await;
            complete_pull(&url_task, &entry_task, tx, pulled, &log_task);
        });
    }
    let pulled = match wait_result(entry.rx.clone()).await {
        Ok(v) => v,
        Err(e) => {
            remove_entry(&url, &entry);
            waiter.finish(false);
            (log)(&format!("[库存] {host}{path} 拉取放弃({e})"));
            return Err(super::plain_502());
        }
    };
    let (status, hdrs, body) = pulled;
    waiter.set_asset(&(status, hdrs.clone(), body.clone()));
    let (tx, rx) = mpsc::channel::<Bytes>(DELIVERY_CHANNEL_CAP);
    let (done_tx, done_rx) = oneshot::channel::<bool>();
    let resp = stream_response(status, &hdrs, rx, done_tx);
    tokio::spawn(async move {
        let mut ok = true;
        let mut off = 0usize;
        while off < body.len() {
            let end = (off + CHUNK_BYTES).min(body.len());
            if tx.send(body.slice(off..end)).await.is_err() {
                ok = false;
                break;
            }
            off = end;
        }
        drop(tx);
        if ok {
            ok = matches!(done_rx.await, Ok(true));
        }
        waiter.finish(ok);
    });
    Ok((resp, "store"))
}

/// 拉取资产：viewscreen 整包 GET，其余分片拉取。
async fn pull_asset(
    host: &str,
    url: &str,
    referer: Option<&str>,
    log: &LogFn,
) -> Result<(u16, Vec<Vec<String>>, Bytes), String> {
    let (up, _fresh) = crate::pool::get_or_build(host, log)
        .await
        .map_err(|e| format!("要通道失败: {e}"))?;
    if host == "viewscreen.githubusercontent.com" {
        super::fetch::pull_whole_plain(up, url, host, log).await
    } else {
        super::fetch::fetch_bytes(&up, host, log, url, referer, &[]).await
    }
}


fn hash_name(url: &str) -> String {
    let digest = Sha256::digest(url.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// 判断缓存目录是否非空。
fn dir_has_files(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|mut it| it.next().is_some())
        .unwrap_or(false)
}

fn load_entry(path: &Path) -> Result<Cached, String> {
    let raw = std::fs::read(path).map_err(|e| e.to_string())?;
    if raw.len() < 4 {
        return Err("文件过短".to_string());
    }
    let hlen = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    if raw.len() < 4 + hlen {
        return Err("头长度越界".to_string());
    }
    let hdrs: Vec<Vec<String>> =
        serde_json::from_slice(&raw[4..4 + hlen]).map_err(|e| format!("头 JSON 解析失败: {e}"))?;
    let body = Bytes::copy_from_slice(&raw[4 + hlen..]);
    Ok(Cached {
        status: 200,
        hdrs,
        body,
    })
}

/// 查磁盘缓存，空目录跳过哈希，坏文件删除。
fn lookup_in(dir: &Path, url: &str) -> Option<Cached> {
    if !dir_has_files(dir) {
        return None;
    }
    let path = dir.join(hash_name(url));
    if !path.is_file() {
        return None;
    }
    match load_entry(&path) {
        Ok(c) => Some(c),
        Err(_) => {
            let _ = std::fs::remove_file(&path);
            None
        }
    }
}

fn save_in(dir: &Path, url: &str, hdrs: &[Vec<String>], body: &[u8]) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("建缓存目录失败({e})"))?;
    let hdr_json = serde_json::to_vec(hdrs).map_err(|e| format!("头序列化失败({e})"))?;
    let hlen = u32::try_from(hdr_json.len()).map_err(|_| "响应头过大".to_string())?;
    let mut buf = Vec::with_capacity(4 + hdr_json.len() + body.len());
    buf.extend_from_slice(&hlen.to_be_bytes());
    buf.extend_from_slice(&hdr_json);
    buf.extend_from_slice(body);
    let tmp = dir.join(format!(
        ".tmp-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    if let Err(e) = std::fs::write(&tmp, &buf) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("写临时文件失败({e})"));
    }
    let dest = dir.join(hash_name(url));
    if let Err(e) = std::fs::rename(&tmp, &dest) {
        // 目标存在时先删旧再改名。
        let _ = std::fs::remove_file(&dest);
        if let Err(e2) = std::fs::rename(&tmp, &dest) {
            let _ = std::fs::remove_file(&tmp);
            return Err(format!("改名失败({e}; {e2})"));
        }
    }
    Ok(())
}

fn remove_in(dir: &Path, url: &str) {
    let _ = std::fs::remove_file(dir.join(hash_name(url)));
}

/// 仅缓存 js/css/font 资产。
fn asset_type_gate(hdrs: &[Vec<String>]) -> bool {
    hdrs.iter()
        .filter(|p| {
            p.first()
                .is_some_and(|k| k.eq_ignore_ascii_case("content-type"))
        })
        .filter_map(|p| p.get(1))
        .any(|ct| {
            let ct = ct.to_ascii_lowercase();
            ct.contains("javascript") || ct.contains("css") || ct.contains("font")
        })
}

fn storable(status: u16, hdrs: &[Vec<String>]) -> bool {
    status == 200 && asset_type_gate(hdrs)
}

/// 同一共享结果最多落盘一次。
fn persist_once(url: &str, entry: &SharedFetch, asset: &PullOk, log: &LogFn) {
    let Some(dir) = cache_dir() else {
        return;
    };
    persist_once_in(&dir, url, entry, asset, log);
}

fn persist_once_in(dir: &Path, url: &str, entry: &SharedFetch, asset: &PullOk, log: &LogFn) {
    let (status, hdrs, body) = asset;
    if !storable(*status, hdrs) {
        return;
    }
    if entry
        .persisted
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }
    let clean: Vec<Vec<String>> = hdrs
        .iter()
        .filter(|p| {
            !p.first()
                .is_some_and(|k| k.eq_ignore_ascii_case("set-cookie"))
        })
        .cloned()
        .collect();
    if let Err(e) = save_in(dir, url, &clean, body) {
        (log)(&format!("[库存] {url} 落盘失败({e})"));
    }
}

/// 重建缓存响应，同名头保留多值。
pub(crate) fn response_from_strings(
    status: u16,
    hdrs: &[Vec<String>],
    body: Bytes,
) -> axum::response::Response<BoxBody> {
    let pairs: Vec<_> = hdrs
        .iter()
        .filter_map(|pair| {
            Some((
                hyper::header::HeaderName::from_bytes(pair.first()?.as_bytes()).ok()?,
                hyper::header::HeaderValue::from_str(pair.get(1)?).ok()?,
            ))
        })
        .collect();
    let mut hdrmap = hyper::HeaderMap::new();
    for (k, v) in pairs {
        hdrmap.append(k, v);
    }
    let mut resp = hyper::Response::builder()
        .status(status)
        .body(crate::server::upstream::full_body(body))
        .unwrap();
    *resp.headers_mut() = hdrmap;
    resp
}

#[cfg(test)]
#[path = "../../tests/server/mitm/cache.rs"]
mod tests;