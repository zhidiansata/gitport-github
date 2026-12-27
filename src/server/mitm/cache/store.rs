//! 库存层：单文件 SQLite 缓存（见 cache_db.rs）+ 后台拉取合并，同 URL 并发只拉一份（在途合并）。
//! 夹层（shelf）分三个独立逻辑容量域：githubassets 15MiB、viewscreen 1.5MiB、主站 worker 100KiB；keep 不设容量、只按 7 天过期。
//! 时间戳与淘汰全部由 cache_db 写线程串行处理：命中先记 TOUCH 再查库，入库同事务内刷 TOUCH 并做本 shelf 超限淘汰。
use super::cache_db;
use crate::server::mitm::plain_502;
use crate::server::upstream::{BoxBody, Incoming};
use crate::util::{lock, LogFn};
use bytes::Bytes;
use std::collections::HashMap;
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

/// 各资产夹层的独立逻辑容量上限（按 SUM(meta.size) 统计，互不挤占）：githubassets 15MiB、viewscreen 1.5MiB、主站 worker 100KiB。
const GITHUB_ASSETS_CAP_BYTES: u64 = 15 * 1024 * 1024;
const VIEWSCREEN_CAP_BYTES: u64 = 1536 * 1024;
const GITHUB_WORKER_CAP_BYTES: u64 = 100 * 1024;

/// 容量配置集中表：shelf 名 → 逻辑上限。keep 不在此表（仅 7 天过期）。
pub(crate) const SHELVES: &[(&str, u64)] = &[
    ("assets/githubassets", GITHUB_ASSETS_CAP_BYTES),
    ("assets/viewscreen", VIEWSCREEN_CAP_BYTES),
    ("assets/github", GITHUB_WORKER_CAP_BYTES),
];

#[cfg(test)]
pub(crate) static STORE_CAP_OVERRIDE: AtomicU64 = AtomicU64::new(0);

/// 测试覆盖单值；生产用各自默认。
fn cap(default: u64) -> u64 {
    #[cfg(test)]
    {
        let o = STORE_CAP_OVERRIDE.load(Ordering::Relaxed);
        if o != 0 {
            return o;
        }
    }
    default
}

/// 某 shelf 的逻辑容量上限；None = 不限容量（keep）。
pub(crate) fn shelf_cap(shelf: &str) -> Option<u64> {
    SHELVES
        .iter()
        .find(|(s, _)| *s == shelf)
        .map(|(_, c)| cap(*c))
}

/// 缓存条目：状态码恒 200 才入库；hdrs 为响应头快照（Set-Cookie 已由调用侧剔除）。
#[derive(Clone)]
pub struct Cached {
    pub status: u16,
    pub hdrs: Vec<Vec<String>>,
    pub body: Bytes,
}

/// 从完整 URL 取 path_and_query（含 query），供按路径分流用。
fn path_of_url(url: &str) -> String {
    url.parse::<http::Uri>()
        .ok()
        .and_then(|u| u.path_and_query().map(|p| p.as_str().to_string()))
        .unwrap_or_default()
}

/// 域分类单点：host+path → (Kind, 夹层名)。只收资产（js/css/font）与 github.com 首页快照；图片/媒体全在 routes.json 归 shard，不进库存。
/// github.com 域下 /assets-cdn/worker/ 前缀（剥 query 后看前缀）按资产待遇（分片拉取、类型门、独立夹层）；带内容哈希的静态 js，与首页快照性质完全不同，不混进首页 keep。
fn classify(host: &str, path: &str) -> Option<(Kind, &'static str)> {
    match host {
        "github.githubassets.com" => Some((Kind::Assets, "assets/githubassets")),
        "viewscreen.githubusercontent.com" => Some((Kind::Whole, "assets/viewscreen")),
        "github.com" => Some(
            if path.split('?').next().unwrap_or("").starts_with("/assets-cdn/worker/") {
                (Kind::Assets, "assets/github")
            } else {
                (Kind::Home, "keep")
            },
        ),
        _ => None,
    }
}

/// 夹层名：assets/ 大夹下按域名分 githubassets / viewscreen / github 三个子夹（各自独立容量域互不挤占）；
/// github.com 再按 path 拆两行——worker 资产进 assets/github，首页进 keep。
fn shelf_of(host: &str, path: &str) -> &'static str {
    classify(host, path).map(|(_, s)| s).unwrap_or("keep")
}

/// 库存域分类（URL 表）：Assets 走分片器、Whole 自管整包 GET（viewscreen 接受 Range 但分段不可靠，不蹭 get_direct 预算）、Home 首页随请求行。
pub(crate) enum Kind {
    Assets,
    Whole,
    Home,
}

/// 按 host + path 分域（查 classify 单表；None = 非库存域）。
pub(crate) fn kind(host: &str, path: &str) -> Option<Kind> {
    classify(host, path).map(|(k, _)| k)
}

/// 首页快照保鲜期（毫秒）：7 天；资产不过期不判定，唯一管理动作是超量淘汰。
const HOME_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// 过期判定（纯函数供钉子）：时间戳超保鲜期 = 过期；ts=0 保守按不过期。
pub(crate) fn is_expired(ts_ms: u64, now_ms: u64) -> bool {
    ts_ms != 0 && now_ms.saturating_sub(ts_ms) > HOME_TTL_MS
}

// 读：秒回

/// 命中 = ((状态, 头快照, 体), 时间戳毫秒)。资产/整包命中在 SELECT 之前先记 TOUCH（内存脏表），
/// 写线程淘汰前会把它刷进 meta.accessed_at，热资产不会被当成旧条目删；首页不刷命中时间（过期按入库时间 created/accessed 判）。
/// touch = 资产/整包行（调用方已算好 Kind，免得这里重新解析 URL 再分类一遍）。
pub(crate) fn take(url: &str, touch: bool) -> Option<(Cached, u64)> {
    // 先标记再查询：已命中的资产在 SELECT 完成前就已带最新访问时间。
    if touch {
        cache_db::mark_touch(url, crate::util::now_ms());
    }
    let row = cache_db::get(url)?;
    Some((
        Cached {
            status: 200,
            hdrs: row.headers,
            body: Bytes::from(row.body),
        },
        row.accessed_at,
    ))
}

// 写：入库 + 越界淘汰（由 cache_db 写线程同事务完成）

/// 入库；非 200、类型门不过不收（返回拒存/失败原因，调用方记日志）；单条无大小上限。
/// 写线程按 shelf 统计逻辑容量并向 store 发命令：入库、刷 TOUCH、超限淘汰在同一事务内完成。
pub(crate) fn put(
    url: &str,
    host: &str,
    status: u16,
    hdrs: &[Vec<String>],
    body: &[u8],
) -> Result<(), String> {
    if status != 200 {
        return Err(format!("非 200({status})"));
    }
    let url_path = path_of_url(url);
    // 资产行（Assets/Whole）过类型门——只收 js/css/font（text/html 200 是错误页）；首页照单全收。分类以 kind() 为唯一源。
    let is_assets = matches!(kind(host, &url_path), Some(Kind::Assets) | Some(Kind::Whole));
    if is_assets
        && !hdrs
            .iter()
            .filter(|p| p.first().is_some_and(|k| k.eq_ignore_ascii_case("content-type")))
            .any(|p| {
                let ct = p.get(1).map(|s| s.to_ascii_lowercase()).unwrap_or_default();
                ct.contains("javascript") || ct.contains("css") || ct.contains("font")
            })
    {
        return Err("资产类型门不过(非 js/css/font)".to_string());
    }
    let shelf = shelf_of(host, &url_path);
    let headers_json = serde_json::to_vec(hdrs).map_err(|e| e.to_string())?;
    cache_db::store(url, shelf, headers_json, body.to_vec())
}

/// 首页夹层定时清扫（定时轮调）：创建时间超 7 天的清掉（同事务删 blob + meta）。
pub(in crate::server::mitm) fn sweep_keep() {
    let now = crate::util::now_ms();
    let cutoff = now.saturating_sub(HOME_TTL_MS);
    let _ = cache_db::sweep_keep(cutoff);
}

// 内容直答：同 URL 合并等一份，独立任务拉取入库

/// 直答共用外壳（资产/整包）：begin 在途合并 → 未命中派独立拉取任务（与浏览器解耦，跳转掐断不伤入库）→ 等结果组装。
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
        tokio::spawn(async move {
            // fut 只有正常返回才会走到 finish；panic/取消时由守卫兜底摘牌并通知等待者。
            let mut guard = PendingGuard {
                url: u.clone(),
                done: false,
            };
            let res = fut.await;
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
            Err(plain_502())
        }
    }
}

// 响应构造与首页随请求入库

/// 由 (状态, 字符串头对, 体) 重建响应（坏头对跳过）；缓存层唯一响应构造器。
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
        hdrmap.insert(k, v);
    }
    let mut resp = hyper::Response::builder()
        .status(status)
        .body(crate::server::upstream::full_body(body))
        .unwrap();
    *resp.headers_mut() = hdrmap;
    resp
}

/// 正文压缩编码：gzip/br/zstd/deflate，其余 identity。
fn body_encoding(v: &str) -> &'static str {
    let t = v.trim();
    if t.eq_ignore_ascii_case("gzip") {
        "gzip"
    } else if t.eq_ignore_ascii_case("br") {
        "br"
    } else if t.eq_ignore_ascii_case("zstd") {
        "zstd"
    } else if t.eq_ignore_ascii_case("deflate") {
        "deflate"
    } else {
        "identity"
    }
}

/// 闸门页标记：GitHub 拿这些页顶替你请求的 URL 回 200，存下会一直显示。
const GATE_MARKERS: &[&str] = &[
    "verify your two-factor authentication",
    "one-time verification of your recently configured 2fa",
    "two_factor_verification",
    "sessions/verified-device",
    "confirm your password",
    "your account has been suspended",
    "you have exceeded a secondary rate limit",
];

/// 首页单条上限：解压后 2MB。
const HOME_MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

/// 首页门检（随请求写入侧）：无 no-store、HTML 完整（</html>）、非闸门页；Ok = 解压明文（这次解压直接给存盘用，不再二次解压），Err = 拒存原因。
/// 解压一次（32MB 封顶）：末 2KB 找 </html> 判完整，头 8KB 嗅探闸门页；>2MB 由调用方尺寸门拒收。
fn home_reject_reason(
    bytes: &[u8],
    enc: &str,
    headers: &http::HeaderMap,
) -> Result<Bytes, &'static str> {
    if headers
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("no-store"))
    {
        return Err("no-store");
    }
    let full = super::super::defuse::decompress_partial(bytes, enc, 32 << 20);
    if !(full.len() >= 7
        && full[full.len().saturating_sub(2048)..]
            .windows(7)
            .any(|w| w == b"</html>"))
    {
        return Err("HTML 不完整");
    }
    let head = String::from_utf8_lossy(&full[..full.len().min(8192)]).to_lowercase();
    if GATE_MARKERS.iter().any(|m| head.contains(m)) {
        return Err("闸门页");
    }
    Ok(Bytes::from(full))
}

/// 随请求入库（首页行）：收干这次请求自己的直连响应 → 门检 → 解压存明文（spawn_blocking 入库，主路径零磁盘等待）→ 原响应照常交回。
/// 收体失败回 502（上游断了）；门检不过只记日志、响应照常交付。
pub(in crate::server::mitm) async fn store_home_response(
    url: &str,
    host: &str,
    log: &LogFn,
    resp: axum::response::Response<BoxBody>,
) -> axum::response::Response<BoxBody> {
    if resp.status() != http::StatusCode::OK {
        return resp; // 非 200 不收
    }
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
            return hyper::Response::builder()
                .status(http::StatusCode::BAD_GATEWAY)
                .body(crate::server::upstream::full_body(Bytes::from_static(
                    b"page collect failed",
                )))
                .unwrap();
        }
    };
    let enc = parts
        .headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .map(body_encoding)
        .unwrap_or("identity");
    // 门检即解压：明文直接给入库用（压缩体不再二次解压）。
    let plain = match home_reject_reason(&collected, enc, &parts.headers) {
        Ok(p) => p,
        Err(why) => {
            (log)(&format!("[缓存] 首页不落盘({why})"));
            return hyper::Response::from_parts(parts, crate::server::upstream::full_body(collected));
        }
    };
    if plain.len() > HOME_MAX_BODY_BYTES {
        (log)(&format!(
            "[缓存] 首页解压后超 2MB({}), 不落盘",
            plain.len()
        ));
        return hyper::Response::from_parts(parts, crate::server::upstream::full_body(collected));
    }
    // 条目头剥压缩痕迹（存的是明文），补明文长度；Set-Cookie 由 snapshot_headers 恒剔除。
    let mut hdrs = super::super::snapshot_headers(
        &parts.headers,
        &["content-encoding", "content-length"],
    );
    hdrs.push(vec!["content-length".to_string(), plain.len().to_string()]);
    let (u, h, lg) = (url.to_string(), host.to_string(), log.clone());
    tokio::task::spawn_blocking(move || {
        if let Err(e) = put(&u, &h, 200, &hdrs, &plain) {
            (lg)(&format!("[缓存] 首页后台入库失败({e})"));
        }
    });
    hyper::Response::from_parts(parts, crate::server::upstream::full_body(collected))
}

// 资产行叫存：在途合并 + 独立任务拉取入库

/// 资产行（githubassets）叫存：独立任务走分片拉取器入库（下个访问者秒回）；防盗链域带 Referer。
pub(in crate::server::mitm) async fn serve_assets(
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
        let store_log = log.clone();
        async move {
            match crate::pool::get_or_build(&h, &lg).await {
                Ok((up, _)) => {
                    match super::fetch::fetch_retried(&up, &h, &u, referer.as_deref(), &[], &lg)
                        .await
                    {
                        Ok((st, hdrs, body)) => {
                            if let Err(e) = put(&u, &h, st, &hdrs, &body) {
                                (store_log)(&format!("[库存] {u} 入库失败({e})"));
                            }
                            let p = u.split("//").nth(1).unwrap_or(&u).to_string();
                            if super::super::quiet::first_time("storeput", &p) {
                                (store_log)(
                                    &format!("[库存] {p} 后台拉取入库 ({}B)", body.len()),
                                );
                            }
                            Ok(Cached { status: st, hdrs, body })
                        }
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(format!("要通道失败: {e}")),
            }
        }
    })
    .await
}

// 整包直答（viewscreen 资产）：池通道整包拉取入库

/// viewscreen 资产整包：池通道发不带 Range 的整包 GET（h2 复用池）；落盘判定：只有资产后缀（css/js/...）入库，总机行已限定 /*.{asset}，页面/埋点不进缓存腿。
/// h1.1 独占拨号已撤——渲染失败的根因是编码标记错腿（br 标记用于不吃 br 的拉取腿 → identity 大体）× 超量淘汰死局，非连接方式。
pub(in crate::server::mitm) async fn serve_whole(
    log: &LogFn,
    host: &str,
    path: &str,
) -> Result<(axum::response::Response<BoxBody>, &'static str), axum::response::Response<BoxBody>> {
    serve_via(log, host, path, |u, lg| {
        let h = host.to_string();
        async move {
            let (up, _fresh) = crate::pool::get_or_build(&h, &lg).await?;
            let (st, hdrs, body) = super::fetch::pull_whole_plain(up, &u, &h, &lg).await?;
            if crate::server::mitm::intent::is_asset_suffix(&u) {
                if let Err(e) = put(&u, &h, st, &hdrs, &body) {
                    (lg)(&format!("[库存] {u} 入库失败({e})"));
                }
            }
            Ok(Cached {
                status: st,
                hdrs,
                body,
            })
        }
    })
    .await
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
#[path = "../../../tests/server/mitm/cache/store.rs"]
mod store_tests;