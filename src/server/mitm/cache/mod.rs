//! 缓存层：单文件 SQLite 缓存库（cache_db.rs）+ 存储策略（store.rs）；本文件负责接请求、读路径和两张任务表。
//! 读路径：先查数据库，成功才把 URL 记入时间戳更新任务表（一个 URL 一条，不存时间戳），未命中登记拉取任务避免重复拉取。
//! 拉取结果拆两份：一份响应给浏览器，一份交 store.rs 入库；拉取通用能力在 mitm::fetch。

use super::switchboard;
use super::upstream::{BoxBody, Incoming};
use crate::util::{lock, LogFn};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

pub(crate) mod cache_db;
pub(crate) mod store;

// 命中任务表：只存 URL 集合，一个 URL 一条任务，不存每个 URL 的时间戳。
// 一批任务落库时统一写同一个最新时间戳（抹平批内毫秒差）；丢一批只影响淘汰顺序。
static TOUCH_TASKS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));
/// 最近一次命中时刻（毫秒）；0 = 当前没有待刷任务。只在持有任务表锁时一起更新。
static LAST_TOUCH_MS: AtomicU64 = AtomicU64::new(0);

/// 读路径成功查到条目后登记：只把 URL 记入内存任务表并刷新去抖时间点，不写库。
/// 任务表从空变非空时唤醒写线程，由它在“最后一次命中安静 500ms”后用同一个最新时间戳批量落库。
pub(crate) fn mark_touch(url: &str) {
    let wake = {
        let mut g = lock(&TOUCH_TASKS);
        let was_empty = g.is_empty();
        g.insert(url.to_string());
        LAST_TOUCH_MS.store(crate::util::now_ms(), Ordering::Release);
        was_empty
    };
    if wake {
        cache_db::wake_touch_writer();
    }
}

/// 写线程取走当前一批 URL 与统一使用的最新时间戳，并清空任务表。
pub(crate) fn drain_touch_tasks() -> Option<(Vec<String>, u64)> {
    let mut g = lock(&TOUCH_TASKS);
    if g.is_empty() {
        LAST_TOUCH_MS.store(0, Ordering::Release);
        return None;
    }
    let urls: Vec<String> = g.drain().collect();
    let ts = LAST_TOUCH_MS.swap(0, Ordering::AcqRel);
    Some((urls, ts))
}

/// 写线程判断去抖窗口用：最近一次命中时刻；0 = 当前无待刷任务。
pub(crate) fn last_touch_ms() -> u64 {
    LAST_TOUCH_MS.load(Ordering::Acquire)
}

// 内容资格表：哪些请求算"内容类"，该进缓存这扇门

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

// 缓存实例

/// 启动缓存库（root 即 .cache/ 目录），不 spawn 任何异步任务。
pub(crate) fn init(root: std::path::PathBuf, log: crate::util::LogFn) {
    cache_db::init(&root, log);
}

/// 正常退出：排空写队列、刷完时间戳、WAL checkpoint 并关闭缓存库。
pub(crate) fn shutdown() {
    cache_db::shutdown();
}

/// 缓存条目：状态码 + 响应头快照 + 正文。
#[derive(Clone)]
pub(crate) struct Cached {
    pub(crate) status: u16,
    pub(crate) hdrs: Vec<Vec<String>>,
    pub(crate) body: Bytes,
}

/// 返回给总机的读入口：None = 缓存不管，总机走直连；Ok((resp, route)) = 缓存应答；Err(bail) = 最终兜底页。
pub(in crate::server::mitm) async fn get(
    ctx: &switchboard::Ctx<'_>,
) -> Option<
    Result<
        (axum::response::Response<BoxBody>, &'static str),
        axum::response::Response<BoxBody>,
    >,
> {
    let switchboard::Ctx { log, req, host, path, .. } = *ctx;
    let kind = store::kind(host, path)?;
    let url = format!("https://{host}{path}");
    // 读取优先查数据库；只有读到才算命中，命中后先把缓存响应交回浏览器。
    if let Some(row) = cache_db::get(&url) {
        let ts = row.ts;
        let cached = Cached {
            status: 200,
            hdrs: row.headers,
            body: Bytes::from(row.body),
        };
        let resp = response_from_strings(cached.status, &cached.hdrs, cached.body);
        if matches!(&kind, store::Kind::Home) {
            // 首页命中不登记时间戳更新任务；交旧响应后在后台核对条目时间并按需更新。
            spawn_home_recheck(ctx, url, ts);
        } else {
            mark_touch(&url);
        }
        return Some(Ok((resp, "store")));
    }
    Some(match kind {
        store::Kind::Home => serve_home(ctx, &url, host, log).await,
        store::Kind::Whole => serve_whole(log, host, path).await,
        store::Kind::Assets => serve_assets(log, req, host, path).await,
    })
}

// 首页随请求行：直连腿（direct_full）拉取 → 收成一份响应数据 → 交 store.rs 一份、浏览器一份

/// 首页缓存命中后后台核对条目时间：过期才用本次请求头重拉首页并入库，失败只记日志。
fn spawn_home_recheck(ctx: &switchboard::Ctx<'_>, url: String, ts: u64) {
    let log = ctx.log.clone();
    let host = ctx.host.to_string();
    let method = ctx.out.method().clone();
    let uri = ctx.out.uri().clone();
    let headers = ctx.out.headers().clone();
    let replay = ctx.replay.clone();
    let info = ctx.info.clone();
    tokio::spawn(async move {
        if !store::is_expired(ts, crate::util::now_ms()) {
            return;
        }
        (log)("[缓存] 首页快照过期, 后台更新中");
        let mut out = match hyper::Request::builder()
            .method(method)
            .uri(uri)
            .body(crate::server::upstream::empty_body())
        {
            Ok(r) => r,
            Err(e) => {
                (log)(&format!("[缓存] 首页后台更新请求构造失败({e})"));
                return;
            }
        };
        *out.headers_mut() = headers;
        let resp = match switchboard::get_direct(&log, &out, &host, &info, &replay).await {
            Ok(r) => r,
            Err(e) => {
                (log)(&format!("[缓存] 首页后台更新失败({e})"));
                return;
            }
        };
        let (parts, body) = resp.into_parts();
        let collected = match super::fetch::collect_stall_bounded(
            body,
            std::time::Duration::from_secs(30),
        )
        .await
        {
            Ok(b) => b,
            Err(e) => {
                (log)(&format!("[缓存] 首页后台收体失败({e})"));
                return;
            }
        };
        let status = parts.status.as_u16();
        if status != 200 {
            (log)(&format!("[缓存] 首页后台更新放弃(状态 {status})"));
            return;
        }
        let hdrs = header_pairs(&parts.headers);
        match store::put(&url, &host, status, &hdrs, &collected) {
            Ok(true) => (log)("[缓存] 首页快照后台更新完成"),
            Ok(false) => (log)("[缓存] 首页后台更新未入库(非缓存域)"),
            Err(e) => (log)(&format!("[缓存] 首页后台更新未落盘({e})")),
        }
    });
}

async fn serve_home(
    ctx: &switchboard::Ctx<'_>,
    url: &str,
    host: &str,
    log: &LogFn,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>> {
    let (rx, first) = begin(url);
    if !first {
        return match wait(rx).await {
            Some(Ok(c)) => Ok((
                response_from_strings(c.status, &c.hdrs, c.body),
                "direct",
            )),
            Some(Err(e)) => {
                (log)(&format!("[缓存] {host} 首页等待拉取失败({e})"));
                Err(super::plain_502())
            }
            None => Err(super::plain_502()),
        };
    }
    let mut guard = PendingGuard {
        url: url.to_string(),
        done: false,
    };
    let resp = match switchboard::direct_full(ctx).await {
        Ok(r) => r,
        Err(bail) => {
            guard.done = true;
            finish(url, Err("直连失败".to_string()));
            return Err(bail);
        }
    };
    let (parts, body) = resp.into_parts();
    let collected = match super::fetch::collect_stall_bounded(
        body,
        std::time::Duration::from_secs(30),
    )
    .await
    {
        Ok(b) => b,
        Err(e) => {
            (log)(&format!("[缓存] 首页收体失败({e})"));
            guard.done = true;
            finish(url, Err(e));
            return Err(super::plain_502());
        }
    };
    let cached = Cached {
        status: parts.status.as_u16(),
        hdrs: header_pairs(&parts.headers),
        body: collected,
    };
    // 拉到了拆成两份：同一份数据分别交给 store.rs（入库资格由 store 判）与浏览器响应。
    if cached.status == 200 {
        if let Err(e) = store::put(url, host, cached.status, &cached.hdrs, &cached.body) {
            (log)(&format!("[缓存] 首页不落盘({e})"));
        }
    }
    guard.done = true;
    finish(url, Ok(cached.clone()));
    Ok((
        response_from_strings(cached.status, &cached.hdrs, cached.body),
        "direct",
    ))
}

// 资产行叫存：在途合并 + 独立任务拉取入库

/// 资产行（githubassets / worker）叫存：未命中登记拉取任务，独立任务走分片拉取器，拉到后交 store.rs 入库（下个访问者秒回）。
async fn serve_assets(
    log: &LogFn,
    req: &hyper::Request<Incoming>,
    host: &str,
    path: &str,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>> {
    let referer = req
        .headers()
        .get("referer")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    serve_via(log, host, path, move |u, lg| {
        let h = host.to_string();
        async move {
            let (up, _) = crate::pool::get_or_build(&h, &lg)
                .await
                .map_err(|e| format!("要通道失败: {e}"))?;
            let (st, hdrs, body) =
                super::fetch::fetch_bytes(&up, &h, &lg, &u, referer.as_deref(), &[]).await?;
            Ok(Cached { status: st, hdrs, body })
        }
    })
    .await
}

// 整包直答（viewscreen 资产）：池通道整包拉取，资产后缀才入库

/// viewscreen 资产整包：池通道发不带 Range 的整包 GET；是否入库（资产后缀/类型门/容量）由 store.rs 判定。
async fn serve_whole(
    log: &LogFn,
    host: &str,
    path: &str,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>> {
    serve_via(log, host, path, |u, lg| {
        let h = host.to_string();
        async move {
            let (up, _fresh) = crate::pool::get_or_build(&h, &lg).await?;
            let (st, hdrs, body) = super::fetch::pull_whole_plain(up, &u, &h, &lg).await?;
            Ok(Cached { status: st, hdrs, body })
        }
    })
    .await
}

/// 直答共用外壳（资产/整包）：begin 在途合并 → 未命中派独立拉取任务 → 等结果 → 把同一份结果交 store.rs 入库并回给浏览器。
/// Ok = (响应, "store")；Err = 最终 502。fetch 只写怎么拉：返回拉取 future。
async fn serve_via<F, Fut>(
    log: &LogFn,
    host: &str,
    path: &str,
    fetch: F,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>>
where
    F: FnOnce(String, LogFn) -> Fut,
    Fut: std::future::Future<Output = Result<Cached, String>> + Send + 'static,
{
    let url = format!("https://{host}{path}");
    let (rx, first) = begin(&url);
    if first {
        let fut = fetch(url.clone(), log.clone());
        let u = url.clone();
        let h = host.to_string();
        let store_log = log.clone();
        tokio::spawn(async move {
            // fut 只有正常返回才会走到 finish；panic/取消时由守卫兜底摘牌并通知等待者。
            let mut guard = PendingGuard {
                url: u.clone(),
                done: false,
            };
            let res = fut.await;
            if let Ok(c) = &res {
                if let Err(e) = store::put(&u, &h, c.status, &c.hdrs, &c.body) {
                    (store_log)(&format!("[库存] {u} 入库失败({e})"));
                }
            }
            guard.done = true;
            finish(&u, res);
        });
    }
    let res = match wait(rx).await {
        Some(res) => res,
        None => Err("拉取任务消失".to_string()),
    };
    match res {
        Ok(c) => Ok((
            response_from_strings(c.status, &c.hdrs, c.body),
            "store",
        )),
        Err(e) => {
            (log)(&format!("[库存] {host}{path} 拉取放弃({e})"));
            Err(super::plain_502())
        }
    }
}

// 响应构造

/// HeaderMap → `[[名, 值]]` 全量快照（保留 Set-Cookie 等全部响应头，供浏览器原样回放；写缓存时由 store.rs 自己剔除 Set-Cookie）。
fn header_pairs(map: &hyper::HeaderMap) -> Vec<Vec<String>> {
    map.iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| vec![k.as_str().to_string(), s.to_string()])
        })
        .collect()
}

/// 由 (状态, 字符串头对, 体) 重建响应（坏头对跳过；同名头用 append 保留多值）；缓存层唯一响应构造器。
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

// 在途合并：同 URL 并发等一份

type PendingTx = tokio::sync::watch::Sender<Option<Result<Cached, String>>>;

static PENDING: LazyLock<Mutex<HashMap<String, PendingTx>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct PendingGuard {
    url: String,
    done: bool,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if !self.done {
            finish(&self.url, Err("拉取任务异常退出".to_string()));
        }
    }
}

/// 在途合并原子原语：同 URL 有任务 = (订阅, false)；没有 = (登记新订阅, true，调用方派任务)；单锁内查+登，杜绝并发双派。
pub(crate) fn begin(
    url: &str,
) -> (
    tokio::sync::watch::Receiver<Option<Result<Cached, String>>>,
    bool,
) {
    let mut g = lock(&PENDING);
    if let Some(tx) = g.get(url) {
        return (tx.subscribe(), false);
    }
    let (tx, rx) = tokio::sync::watch::channel(None);
    g.insert(url.to_string(), tx);
    (rx, true)
}

/// 任务收尾：发结果给全部订阅者并摘牌；任务 panic/取消时由 PendingGuard 兜底调用，不会楔死订阅者。
pub(crate) fn finish(url: &str, res: Result<Cached, String>) {
    if let Some(tx) = lock(&PENDING).remove(url) {
        let _ = tx.send(Some(res));
    }
}

/// 等待在途结果；返回 None = 订阅通道关闭，按失败处理。
pub(crate) async fn wait(
    mut rx: tokio::sync::watch::Receiver<Option<Result<Cached, String>>>,
) -> Option<Result<Cached, String>> {
    rx.wait_for(|r| r.is_some())
        .await
        .ok()
        .and_then(|r| r.clone())
}

#[cfg(test)]
#[path = "../../../tests/tmpdir.rs"]
pub(crate) mod tmpdir;

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/gate_tests.rs"]
mod gate_tests;