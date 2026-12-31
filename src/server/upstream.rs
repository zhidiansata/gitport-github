//! 上游请求改写：发往上游的头契约、分片范围解析与共享常量。
//! 体类型与 h2 客户端原语归 robot::h2client，这里转出保持调用方路径不变。
pub use crate::robot::h2client::{
    empty_body, full_body, h2_recv_response, h2_open_stream, h2_send, h2_spawn_pump,
    is_hop_by_hop, BoxBody, Incoming,
};
// 仅单测直接调用；生产代码只经 h2_request_head 内部使用。
#[cfg(test)]
pub use crate::robot::h2client::strip_credentials;
pub(crate) use crate::robot::h2client::h2_request_head;

use crate::encoding::accepts_token;
use http::Uri;

/// 响应头预算超时错误码。
pub const ERR_BUDGET_TIMEOUT: &str = "响应预算超时";

/// 流式直通等待响应头的预算（1800s）。
pub const STREAM_HEAD_BUDGET_SECS: u64 = 1800;

/// 后台请求统一使用浏览器 UA。
pub const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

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

/// 内容域响应头预算 2s（会话域 2.5s 见 switchboard）。
pub const REQUEST_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

#[cfg(test)]
#[path = "../tests/server/upstream.rs"]
mod tests;
