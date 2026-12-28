//! 上游工具：h2 开流、头处理、压缩协商与共享类型。
use crate::pool::ledger::{conn_pool, now_secs, H2Upstream};
use crate::util::{lock, LogFn};
use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use bytes::Bytes;
use http::Uri;
use http_body_util::BodyExt;

/// 响应头预算超时错误码。
pub const ERR_BUDGET_TIMEOUT: &str = "响应预算超时";

pub const STREAM_HEAD_BUDGET_SECS: u64 = 1800;

/// 后台请求统一使用浏览器 UA。
pub const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/// hop-by-hop 头列表。
pub fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" | "te"
    )
}

/// 纯 CDN 域剥除 Cookie 与 Authorization。
pub fn strip_credentials(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    h == "githubassets.com"
        || h.ends_with(".githubassets.com")
        || h == "github.io"
        || h.ends_with(".github.io")
}

pub(crate) fn h2_request_head(out: &hyper::Request<BoxBody>) -> Result<hyper::Request<()>, String> {
    // 按 :authority 判断是否剥凭据。
    let strip = out
        .uri()
        .authority()
        .map(|a| strip_credentials(a.host()))
        .unwrap_or(false);
    let mut builder = hyper::Request::builder()
        .method(out.method())
        .uri(out.uri());
    for (k, v) in out.headers() {
        let low = k.as_str().to_lowercase();
        if is_hop_by_hop(&low) {
            continue;
        }
        if strip && matches!(low.as_str(), "cookie" | "authorization") {
            continue;
        }
        builder = builder.header(k, v);
    }
    builder.body(()).map_err(|e| e.to_string())
}
/// 在途流计数凭据，随 body 生命周期增减。
pub struct StreamGuard {
    inflight: Arc<AtomicU32>,
}

impl StreamGuard {
    fn new(inflight: Arc<AtomicU32>) -> Self {
        inflight.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self { inflight }
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.inflight
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// 等待 h2 响应并构造流式响应。
pub async fn h2_recv_response(
    resp_fut: h2::client::ResponseFuture,
    guard: StreamGuard,
) -> Result<hyper::Response<BoxBody>, String> {
    let resp = resp_fut.await.map_err(|e| format!("h2 响应: {e}"))?;
    let (parts, mut recv) = resp.into_parts();
    let body_stream = futures_util::stream::poll_fn(move |cx| {
        // guard 随 body 存活并归还槽位。
        let _keep = &guard;
        match recv.poll_data(cx) {
        std::task::Poll::Ready(Some(Ok(chunk))) => {
            let _ = recv.flow_control().release_capacity(chunk.len());
            std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))))
        }
        std::task::Poll::Ready(Some(Err(e))) => {
            std::task::Poll::Ready(Some(Err(std::io::Error::other(e))))
        }
        std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        std::task::Poll::Pending => std::task::Poll::Pending,
        }
    });
    Ok(hyper::Response::from_parts(
        parts,
        BoxBody::new(http_body_util::StreamBody::new(body_stream)),
    ))
}
/// 开流三步：等配额、剥逐跳头、发头帧。
pub async fn h2_open_stream(
    up: &H2Upstream,
    out: &hyper::Request<BoxBody>,
    eos: bool,
) -> Result<
    (
        h2::client::ResponseFuture,
        h2::SendStream<Bytes>,
        StreamGuard,
    ),
    String,
> {
    // 开流时刷新连接空闲期。
    {
        let mut g = lock(conn_pool());
        if let Some(c) = g.get_mut(&up.id) {
            c.last_used = now_secs();
        }
    }
    let mut send = up.send.clone();
    send = send.ready().await.map_err(|e| format!("h2 流配额: {e}"))?;
    let (fut, stream) = send
        .send_request(h2_request_head(out)?, eos)
        .map_err(|e| format!("h2 发送: {e}"))?;
    // 流建出后才计入在途。
    Ok((fut, stream, StreamGuard::new(up.inflight.clone())))
}

pub async fn h2_send(
    up: &H2Upstream,
    out: &hyper::Request<BoxBody>,
    body: &Option<Bytes>,
) -> Result<hyper::Response<BoxBody>, String> {
    let has_body = body.as_ref().is_some_and(|b| !b.is_empty());
    let (resp_fut, mut send_stream, guard) = h2_open_stream(up, out, !has_body).await?;
    if has_body {
        send_stream
            .send_data(body.as_ref().unwrap().clone(), true)
            .map_err(|e| format!("h2 请求体: {e}"))?;
    }
    h2_recv_response(resp_fut, guard).await
}
/// 按对端窗口发送请求体，断开不补 EOS。
pub fn h2_spawn_pump(
    mut send: h2::SendStream<Bytes>,
    mut body: BoxBody,
    log: LogFn,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut sent: u64 = 0;
        loop {
            let frame = match body.frame().await {
                Some(Ok(f)) => f,
                Some(Err(e)) => {
                    (log)(&format!(
                        "[上游] 请求体转发中止(已发 {sent}B): 客户端读取失败 {e}"
                    ));
                    return;
                }
                None => break,
            };
            let mut chunk = match frame.into_data() {
                Ok(d) => d,
                Err(_) => break, // 尾帧（trailer 类）：按体结束处理
            };
            while !chunk.is_empty() {
                send.reserve_capacity(chunk.len());
                match std::future::poll_fn(|cx| send.poll_capacity(cx)).await {
                    Some(Ok(n)) if n > 0 => {
                        let piece = chunk.split_to(n.min(chunk.len()));
                        sent += piece.len() as u64;
                        if let Err(e) = send.send_data(piece, false) {
                            (log)(&format!("[上游] 请求体转发中止(已发 {sent}B): {e}"));
                            return;
                        }
                    }
                    Some(Ok(_)) => {} // 授予 0：继续等下次窗口唤醒
                    Some(Err(e)) => {
                        (log)(&format!(
                            "[上游] 请求体转发流控窗口错误(已发 {sent}B): {e}"
                        ));
                        return;
                    }
                    None => {
                        (log)(&format!("[上游] 请求体转发: 上游重置流(已发 {sent}B)"));
                        return;
                    }
                }
            }
        }
        let _ = send.send_data(Bytes::new(), true);
        (log)(&format!("[上游] 请求体转发完成: {sent}B"));
    })
}
/* ---------- h1 发送原语（仅单测用） ---------- */

/// h1 发送前改 origin-form 并显式补 Host。
#[cfg(test)]
pub(crate) fn h1_origin_form(mut req: hyper::Request<BoxBody>) -> Result<hyper::Request<BoxBody>, String> {
    let host = req
        .uri()
        .host()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| format!("h1 请求缺 authority: {}", req.uri()))?
        .to_string();
    let origin = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    *req.uri_mut() = origin
        .parse()
        .map_err(|e| format!("origin-form 改写失败({origin}): {e}"))?;
    let value = hyper::header::HeaderValue::from_str(&host)
        .map_err(|e| format!("host 头构造失败({host}): {e}"))?;
    req.headers_mut().insert("host", value);
    Ok(req)
}

pub const MAX_REPLAY_BODY: usize = 1024 * 1024;

/// 判断客户端是否接受指定压缩编码。
fn accepts_token<B>(req: &hyper::Request<B>, token: &str) -> bool {
    req.headers()
        .get("accept-encoding")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',').any(|item| {
                // 按分号切段并去除空白，首段精确等于 token。
                let parts: Vec<String> = item
                    .split(';')
                    .map(|p| p.chars().filter(|c| !c.is_whitespace()).collect())
                    .collect();
                match parts.first() {
                    Some(p) if p.eq_ignore_ascii_case(token) => {}
                    _ => return false,
                }
                // 有 q 参数时以第一个 q 为准。
                parts[1..]
                    .iter()
                    .find_map(|p| p.strip_prefix("q="))
                    .map_or(true, |q| {
                        !(q == "0"
                            || q.strip_prefix("0.").is_some_and(|r| r.chars().all(|c| c == '0')))
                    })
            })
        })
}

/// 解析 `bytes a-b/total`，长度未知记 None。
pub(crate) fn parse_content_range(s: &str) -> Option<(u64, u64, Option<u64>)> {
    let (unit, rest) = s.split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (range, total) = rest.split_once('/')?;
    let total = match total.trim() {
        "*" => None,
        t => Some(t.parse::<u64>().ok()?),
    };
    let (a, b) = range.trim().split_once('-')?;
    Some((
        a.trim().parse::<u64>().ok()?,
        b.trim().parse::<u64>().ok()?,
        total,
    ))
}

/// 重写上游请求并按压缩标记协商编码，未知时发送全部编码。
pub fn upstream_request<B>(
    req: &hyper::Request<B>,
    host: &str,
) -> Result<hyper::Request<BoxBody>, String> {
    let method = req.method().clone();
    let path = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let uri: Uri = format!("https://{host}{path}")
        .parse()
        .map_err(|_| format!("非法上游 URI: {host}{path}"))?;
    let mut out = hyper::Request::builder().method(method).uri(uri);
    // accept-encoding 由压缩标记决定，代理头一律剥除。
    for (k, v) in req.headers() {
        let low = k.as_str().to_lowercase();
        if low == "accept-encoding" || low == "proxy-connection" || low == "proxy-authorization" {
            continue;
        }
        out = out.header(k, v);
    }
    let mark = crate::settings::encoding_of(host);
    if let Some(enc) = mark.accept_value(
        accepts_token(req, "br"),
        accepts_token(req, "zstd"),
        accepts_token(req, "gzip"),
        accepts_token(req, "deflate"),
    ) {
        out = out.header("accept-encoding", enc);
    }
    out.body(empty_body()).map_err(|e| e.to_string())
}

/// 仅在发过 br 且响应为清单内编码时更新压缩能力，identity 不记结论。
pub fn infer_encoding(
    sent_accept: Option<&str>,
    got_encoding: Option<&str>,
) -> Option<crate::settings::Encoding> {
    let sent = sent_accept?;
    if !sent
        .split(',')
        .any(|t| t.trim().eq_ignore_ascii_case("br"))
    {
        return None;
    }
    // 无压缩头或 identity 时不更新结论。
    let got = got_encoding?.trim();
    if got.eq_ignore_ascii_case("identity") || got.is_empty() {
        return None;
    }
    // 响应编码不在发送清单内时不更新结论。
    if !sent
        .split(',')
        .any(|t| t.trim().eq_ignore_ascii_case(got))
    {
        return None;
    }
    if got.eq_ignore_ascii_case("br") {
        Some(crate::settings::Encoding::Br)
    } else if got.eq_ignore_ascii_case("zstd") {
        Some(crate::settings::Encoding::Zstd)
    } else if got.eq_ignore_ascii_case("gzip") {
        Some(crate::settings::Encoding::Gzip)
    } else if got.eq_ignore_ascii_case("deflate") {
        Some(crate::settings::Encoding::Deflate)
    } else {
        None
    }
}

/// 观察响应压缩编码并记表。
pub fn observe_encoding(
    host: &str,
    sent_accept: Option<&str>,
    got_encoding: Option<&str>,
) -> bool {
    let Some(mark) = infer_encoding(sent_accept, got_encoding) else {
        return false;
    };
    crate::settings::note_encoding(host, mark)
}

/// 首次得出压缩结论时写回 settings.json。
pub(crate) fn observe(host: &str, sent: Option<&str>, headers: &hyper::HeaderMap, log: &LogFn) {
    let got = headers.get("content-encoding").and_then(|v| v.to_str().ok());
    if observe_encoding(host, sent, got) {
        (log)(&format!(
            "[压缩] {host} 实测 {}, 已记入 settings.json",
            got.unwrap_or("identity")
        ));
    }
}

pub fn prepend_body(prefix: Vec<bytes::Bytes>, tail: BoxBody) -> BoxBody {
    use futures_util::StreamExt;
    let tail_stream = http_body_util::BodyExt::into_data_stream(tail);
    let stream = futures_util::stream::iter(
        prefix
            .into_iter()
            .map(|b| Ok::<_, std::io::Error>(hyper::body::Frame::data(b))),
    )
    .chain(tail_stream.map(|r| r.map(hyper::body::Frame::data)));
    BoxBody::new(http_body_util::StreamBody::new(stream))
}

/* ---------- 服务层共用体类型：体别名与构造器、请求预算 ---------- */

pub type BoxBody = http_body_util::combinators::BoxBody<Bytes, std::io::Error>;
pub type Incoming = hyper::body::Incoming;

/// 构造 BoxBody 并映射 IO 错误。
pub fn empty_body() -> BoxBody {
    BoxBody::new(http_body_util::Empty::<Bytes>::new().map_err(std::io::Error::other))
}

pub fn full_body(b: Bytes) -> BoxBody {
    BoxBody::new(http_body_util::Full::new(b).map_err(std::io::Error::other))
}

/// 其他域响应头预算 2s。
pub const REQUEST_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

#[cfg(test)]
#[path = "../tests/server/upstream.rs"]
mod tests;
 
