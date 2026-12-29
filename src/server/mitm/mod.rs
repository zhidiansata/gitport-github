//! MITM 代理主体：本地终结 TLS 并转发请求，分诊由 switchboard 负责。
use super::upstream::{self, BoxBody, Incoming};
use crate::certgen::Authority;
use crate::base;
use crate::pool;
use crate::base::LogFn;
use bytes::Bytes;
use http::{HeaderValue, Method, StatusCode};
use http_body_util::BodyExt;
use hyper_util::rt::TokioExecutor;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) mod cache;
pub(crate) mod fetch;
pub(crate) mod download;
 mod defuse;
pub(crate) mod intent;
 mod switchboard;
pub(crate) mod quiet {
//! 日志降噪：重复样板日志按 host 限流，连接记账每 60s 聚合。

use crate::server::upstream::ERR_BUDGET_TIMEOUT;
use crate::base::LogFn;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

fn seen() -> &'static Mutex<HashSet<String>> {
    static S: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(HashSet::new()))
}

/// 每 host 60s 日志窗口统计。
struct Win {
    n: u64,
    sum: u64,
    since: Instant,
    last_ip: String,
    last_text: String,
}

impl Win {
    fn start() -> Self {
        Self {
            n: 0,
            sum: 0,
            since: Instant::now(),
            last_ip: String::new(),
            last_text: String::new(),
        }
    }
}

fn windows() -> &'static Mutex<HashMap<String, Win>> {
    static W: OnceLock<Mutex<HashMap<String, Win>>> = OnceLock::new();
    W.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 判断样板日志是否首次出现。
pub(crate) fn first_time(tag: &str, host: &str) -> bool {
    let mut g = seen().lock().unwrap();
    if g.len() >= 512 {
        g.clear();
    }
    g.insert(format!("{tag}\u{1}{host}"))
}

/// 复用连接记账公共流程。
fn with_window(key: String, ip: &str, f: impl FnOnce(&mut Win)) {
    let mut g = windows().lock().unwrap();
    if g.len() >= 128 {
        g.clear();
    }
    let e = g.entry(key).or_insert_with(Win::start);
    e.n += 1;
    e.last_ip = ip.to_string();
    f(e);
}

/// 复用连接成功记账。
pub(super) fn note_reuse(log: &LogFn, host: &str, ip: &str, ms: u64) {
    with_window(format!("ok\u{1}{host}"), ip, |e| {
        e.sum += ms;
        if e.since.elapsed() >= Duration::from_secs(60) {
            let last = e.last_ip.clone();
            (log)(&format!(
                "[上游] {host} 复用连接 {} 次, 均 {}ms, 最近 {last}",
                e.n,
                e.sum / e.n
            ));
            e.n = 0;
            e.sum = 0;
            e.since = Instant::now();
        }
    });
}

/// 复用连接失败记账，区分断链与超时。
pub(super) fn note_reuse_failure(log: &LogFn, host: &str, ip: &str, why: &str, budget: Duration) {
    let timeout = why == ERR_BUDGET_TIMEOUT;
    let text = if timeout {
        format!("响应超时({}s) 放弃复用", budget.as_secs())
    } else {
        format!("连接已断({why})")
    };
    with_window(format!("fail\u{1}{host}"), ip, |e| {
        if timeout {
            e.sum += 1;
        }
        e.last_text = text.clone();
        if e.n == 1 {
            (log)(&format!("[MITM] {host} 复用失败({text}), IP {ip}, 重新建连"));
            return;
        }
        if e.since.elapsed() >= Duration::from_secs(60) {
            let (n, t, last_ip, last_text) = (e.n, e.sum, e.last_ip.clone(), e.last_text.clone());
            (log)(&format!(
                "[MITM] {host} 60s 内复用失败 {n} 次(超时 {t} / 断开 {}), 最近: {last_text}, IP {last_ip}",
                n - t
            ));
            e.n = 0;
            e.sum = 0;
            e.since = Instant::now();
        }
    });
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/quiet.rs"]
mod tests;
}
use defuse::gh_defuse;

pub fn mitm_scope(authority: Option<&Arc<Authority>>, host: &str) -> bool {
    if authority.is_none() || !crate::settings::mitm() {
        return false;
    }
    crate::robot::route::is_managed(host)
}
pub async fn handle_connect_mitm<S>(
    srv: &crate::server::ProxyServer,
    mut client: S,
    host: &str,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;
    if client
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }
    // 调用侧已由 mitm_scope 过滤。
    let acceptor = crate::certgen::tls_acceptor_of(srv.authority.as_ref().expect("mitm_scope 已确认 authority"));
    let accept = tokio::time::timeout(
        Duration::from_secs(15),
        tokio_boring::accept(&acceptor, client),
    )
    .await;
    let Ok(Ok(tls)) = accept else {
        (srv.log)(&format!("[MITM] {host} 客户端握手失败"));
        return;
    };
    let alpn = tls
        .ssl()
        .selected_alpn_protocol()
        .map(|p| p.to_vec())
        .unwrap_or_default();
    let log = srv.log.clone();
    let svc = hyper::service::service_fn(move |req| {
        let log = log.clone();
        async move { Ok::<_, std::convert::Infallible>(proxy_http(log, req).await) }
    });
    let result = if alpn == b"h2" {
        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            // h2 窗口设为 2^31−1，背压靠 release_capacity。
            .initial_stream_window_size(i32::MAX as u32)
            .initial_connection_window_size(i32::MAX as u32)
            .serve_connection(hyper_util::rt::TokioIo::new(tls), svc)
            .await
    } else {
        hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(tls), svc)
            .await
    };
    if let Err(e) = result {
        let msg = e.to_string();
        // 浏览器断开不刷屏，协议错误保留。
        let benign = msg.contains("connection error")
            || e.is_incomplete_message()
            || e.is_closed()
            || e.is_body_write_aborted();
        // h1 写体失败按客户端断开处理，同 host 限一条。
        if client_gone_text(&msg) {
            if quiet::first_time("client-gone", host) {
                (srv.log)(&format!("[MITM] {host} 客户端已断开"));
            }
        } else if !benign {
            (srv.log)(&format!("[MITM] {host} 服务层错误: {e}"));
        }
    }
}

/// 识别客户端提前断开的错误文案。
fn client_gone_text(msg: &str) -> bool {
    msg.contains("error writing a body to connection")
        || msg.contains("broken pipe")
        || msg.contains("connection reset")
        || msg.contains("connection closed")
}
/// 命中的上游 (ip, id)，供风控重试精确摘通道。
pub(super) type UpstreamInfo = Arc<Mutex<(String, u64)>>;

#[derive(Clone)]
pub(super) struct PeekRaw(pub Vec<Bytes>);
/// 代理主体：TLS 解密后的请求收发与流式直通。
async fn proxy_http(
    log: LogFn,
    mut req: hyper::Request<Incoming>,
) -> axum::response::Response<BoxBody> {
    // h2 用 :authority，h1 回退 Host 头。
    let mut host = {
        let from_uri = crate::server::host_only(req.uri().host().unwrap_or("")).to_lowercase();
        if from_uri.is_empty() {
            req.headers()
                .get("host")
                .and_then(|v| v.to_str().ok())
                .map(|h| crate::server::host_only(h).to_lowercase())
                .unwrap_or_default()
        } else {
            from_uri
        }
    };
    // 隧道内 host 自报，必须复核。
    if !crate::robot::route::is_managed(&host) {
        (log)(&format!("[拒绝] {host} 非受管域名, 不做开放转发(仅加速 GitHub 系)"));
        return plain_502();
    }
    // 主站 /zip/refs/... 死路径内部转 codeload。
    if let Some(alias) = codeload_alias_host(&host, req.uri().path()) {
        host = alias.to_string();
        if let Some(v) = req.headers_mut().get_mut(http::header::HOST) {
            *v = HeaderValue::from_static("codeload.github.com");
        }
    }
    let info = UpstreamInfo::default();
    let Ok(out) = upstream::upstream_request(&req, &host) else {
        return mitm_unavailable(&req, &host, "上游请求构造失败, 代理正在按表自动重试。");
    };

    let path = path_of(req.uri());
    // git 智能协议 POST 等走流式。
    let mut streaming_reason = stream_decision(req.method(), &path, declared_content_len(&req));
    let mut overflow_prefix: Option<Vec<u8>> = None;
    let mut replay: Option<Bytes> = None;
    if streaming_reason.is_none() {
        let mut buf = Vec::new();
        let limit = upstream::MAX_REPLAY_BODY + 1;
        while let Some(frame) = http_body_util::BodyExt::frame(req.body_mut()).await {
            match frame {
                Ok(f) => {
                    if let Ok(data) = f.into_data() {
                        buf.extend_from_slice(&data);
                        if buf.len() > limit {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        if buf.len() > upstream::MAX_REPLAY_BODY {
            streaming_reason = Some("实际超限(缓冲转流式)");
            overflow_prefix = Some(buf);
        } else if !buf.is_empty() {
            replay = Some(Bytes::from(buf));
        }
    }
    if let Some(reason) = streaming_reason {
        let body = match overflow_prefix {
            Some(prefix) => {
                upstream::prepend_body(vec![Bytes::from(prefix)], incoming_to_body(req.into_body()))
            }
            None => incoming_to_body(req.into_body()),
        };
        return stream_passthrough(&log, &out, &host, &info, body, reason).await;
    }
    let out_body = match &replay {
        Some(b) => out.map(|_| upstream::full_body(b.clone())),
        None => out,
    };
    // 统一附加路由诊断头。
    let ctx = switchboard::Ctx {
        log: &log,
        req: &req,
        out: &out_body,
        host: &host,
        path: &path,
        info: &info,
        replay: &replay,
    };
    let (resp, route) = match switchboard::dispatch(&ctx).await {
            Ok(v) => v,
            Err(bail) => {
                (log)(&format!(
                    "[请求] {host}{path} -> {} (不可用兜底)",
                    bail.status()
                ));
                return bail;
            }
        };
    write_upstream(&log, resp, route, &host, &path)
}
/// github.com 的 codeload 死路径改由 codeload 应答。
fn codeload_alias_host(host: &str, path: &str) -> Option<&'static str> {
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    (host == "github.com"
        && segs.len() >= 4
        && matches!(segs[2], "zip" | "tar.gz")
        && segs[3] == "refs")
    .then_some("codeload.github.com")
}

fn stream_decision(method: &Method, path: &str, declared_len: Option<u64>) -> Option<&'static str> {
    if *method == Method::GET || *method == Method::HEAD {
        return None;
    }
    if *method == Method::POST
        && (path.ends_with("/git-receive-pack") || path.ends_with("/git-upload-pack"))
    {
        return Some("git 智能协议");
    }
    if declared_len.is_some_and(|n| n as usize > upstream::MAX_REPLAY_BODY) {
        return Some("声明超限");
    }
    None
}
fn declared_content_len(req: &hyper::Request<Incoming>) -> Option<u64> {
    req.headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
}
fn incoming_to_body(body: Incoming) -> BoxBody {
    BoxBody::new(body.map_err(std::io::Error::other))
}
fn plain_502() -> axum::response::Response<BoxBody> {
    axum::response::Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(upstream::full_body(Bytes::from_static(
            b"upstream unavailable",
        )))
        .unwrap()
}
/// 响应头转键值快照，剔除 set-cookie。
pub(super) fn snapshot_headers(
    map: &hyper::HeaderMap,
    extra_exclude: &[&str],
) -> Vec<Vec<String>> {
    map.iter()
        .filter(|(k, _)| {
            !k.as_str().eq_ignore_ascii_case("set-cookie")
                && !extra_exclude
                    .iter()
                    .any(|x| k.as_str().eq_ignore_ascii_case(x))
        })
        .map(|(k, v)| vec![k.as_str().to_string(), v.to_str().unwrap_or("").to_string()])
        .collect()
}
/// 流式直通响应体，泵失败不覆盖已交付响应。
async fn stream_passthrough(
    log: &LogFn,
    out: &hyper::Request<BoxBody>,
    host: &str,
    info: &UpstreamInfo,
    body: BoxBody,
    reason: &str,
) -> axum::response::Response<BoxBody> {
    let path = path_of(out.uri());
    let t0 = Instant::now();
    let mut body = Some(body);
    let (fut, send, guard, up) = 'conn: {
        let cached = crate::pool::ledger::cached_for_host(host);
        if let Some(up) = cached {
            match upstream::h2_open_stream(&up, out, false).await {
                Ok((fut, send, guard)) => break 'conn (fut, send, guard, up),
                Err(e) => {
                    pool::note_failure(host, &up.ip, Some(up.id)).await;
                    (log)(&format!("[流式] {host}{path} 缓存连接失效({e}), 新拨重试"));
                }
            }
        }
        // 缓存腿开流失败必须全新拨号。
        match crate::robot::build(host, log, true).await {
            Ok(up) => match upstream::h2_open_stream(&up, out, false).await {
                Ok((fut, send, guard)) => break 'conn (fut, send, guard, up),
                Err(e) => {
                    pool::note_failure(host, &up.ip, Some(up.id)).await;
                    (log)(&format!("[流式] {host}{path} 新拨连接握手即死({e})"));
                }
            },
            Err(e) => (log)(&format!("[流式] {host}{path} 拨号失败: {e}")),
        }
        (log)(&format!("[流式] {host}{path} 两条连接腿均失败, 放弃"));
        return plain_502();
    };
    let pump = body
        .take()
        .map(|b| upstream::h2_spawn_pump(send, b, log.clone()));
    let timed = tokio::time::timeout(
        std::time::Duration::from_secs(upstream::STREAM_HEAD_BUDGET_SECS),
        upstream::h2_recv_response(fut, guard),
    )
    .await;
    match timed {
        Ok(Ok(resp)) => {
            *info.lock().unwrap() = (up.ip.clone(), up.id);
            pool::cursor_note(host, &up.ip);
            (log)(&format!(
                "[流式] {host}{path} 直通({reason}), 响应头 {}ms",
                t0.elapsed().as_millis()
            ));
            // git 智能协议 POST 请求侧流式，不参与断开诊断。
            write_upstream(&log, resp, "stream", host, &path)
        }
        Ok(Err(e)) => {
            if let Some(h) = &pump {
                h.abort();
            }
            (log)(&format!("[流式] {host}{path} 上游响应失败: {e}"));
            plain_502()
        }
        Err(_) => {
            if let Some(h) = &pump {
                h.abort();
            }
            (log)(&format!(
                "[流式] {host}{path} 响应头预算({}s)超时",
                upstream::STREAM_HEAD_BUDGET_SECS
            ));
            plain_502()
        }
    }
}
pub(super) fn path_of(uri: &http::Uri) -> String {
    uri.path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_default()
}
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// 静音 github.com /raw/ 引路 302 的日志。
fn is_raw_redirect(host: &str, status: StatusCode, path: &str) -> bool {
    host == "github.com"
        && status.is_redirection()
        && path.split('?').next().unwrap_or("").contains("/raw/")
}

fn write_upstream(
    log: &LogFn,
    resp: hyper::Response<BoxBody>,
    route: &str,
    host: &str,
    path: &str,
) -> axum::response::Response<BoxBody> {
    // 遥测、库存命中与 raw 引路 302 不上日志。
    if route != "telemetry"
        && route != "store"
        && !is_raw_redirect(host, resp.status(), path)
    {
        (log)(&format!("[请求] {host}{path} -> {} ({route})", resp.status()));
    }
    let (mut parts, body) = resp.into_parts();
    parts.headers.remove("connection");
    parts.headers.remove("transfer-encoding");
    let prefix = parts
        .extensions
        .remove::<PeekRaw>()
        .map(|p| p.0)
        .unwrap_or_default();
    let out_body = if prefix.is_empty() {
        body // BoxBody 错误已是 io::Error
    } else {
        upstream::prepend_body(prefix, body)
    };
    axum::response::Response::from_parts(parts, out_body)
}

fn mitm_unavailable(
    req: &hyper::Request<Incoming>,
    host: &str,
    reason: &str,
) -> axum::response::Response<BoxBody> {
    if req.method() != Method::GET {
        return plain_502();
    }
    let ui_port = base::webui_port();
    let host = html_escape(host);
    let html = format!(
        "<!doctype html><html lang=\"zh\"><head><meta charset=\"utf-8\">\
<meta http-equiv=\"refresh\" content=\"8\"><title>{host} 暂时不可用</title>\
<style>body{{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;\
background:#0b0e14;color:#e8ecf3;font-family:\"Segoe UI\",\"Microsoft YaHei\",sans-serif}}\
.c{{max-width:420px;padding:40px;text-align:center;line-height:1.8}}\
.dot{{width:10px;height:10px;border-radius:50%;background:#d29922;display:inline-block;\
margin-right:10px;animation:p 1.2s ease-out infinite}}\
@keyframes p{{0%{{box-shadow:0 0 0 0 rgba(210,153,34,.4)}}70%{{box-shadow:0 0 0 8px rgba(210,153,34,0)}}100%{{box-shadow:0 0 0 0 rgba(210,153,34,0)}}}}\
h1{{font-size:19px;margin:0 0 14px}}p{{font-size:13.5px;color:#98a2b3;margin:6px 0}}\
code{{font-family:Consolas,monospace;color:#3fb950}}a{{color:#3fb950;text-decoration:none}}</style></head>\
<body><div class=\"c\"><h1><span class=\"dot\"></span>{host} 暂时不可用</h1>\
<p>{reason}</p>\
<p>本页每 8 秒自动刷新, 窗口一过即可打开。</p>\
<p>状态可查看工作台 <a href=\"http://127.0.0.1:{ui_port}\">127.0.0.1:{ui_port}</a>。</p>\
</div></body></html>",
    );
    axum::response::Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .header("content-type", "text/html; charset=utf-8")
        .header("retry-after", "8")
        .body(upstream::full_body(Bytes::from(html)))
        .unwrap()
}
#[cfg(test)]
#[path = "../../tests/server/mitm/mod.rs"]
mod tests;
