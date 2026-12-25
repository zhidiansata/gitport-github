//! 探路辅助：探测 Range 请求大小常量 + 探路响应判定工具。

use crate::server::upstream::{parse_content_range, BoxBody};
use bytes::Bytes;
use http_body_util::BodyExt;
use std::time::Instant;

/// 探测 Range 请求大小：并行探路胜者把它整片跑完落 part(0)，就是文件开头，不浪费。
pub const PROBE_LEN: u64 = 512 * 1024;

/// 限时等首帧的结果：Got = 首个非空数据帧；其余三种收手原因由调用方各自处置。
pub(crate) enum FirstFrame {
    Got(Bytes),
    FrameErr(std::io::Error),
    Ended,
    Timeout,
}

/// 限时等首个非空数据帧（200 流式切换专用）：空帧（h2 头帧）跳过，错误/流尽/超时收手；body 所有权原样奉还。
pub(crate) async fn first_data_frame(body: BoxBody, deadline: Instant) -> (FirstFrame, BoxBody) {
    let mut body = body;
    loop {
        let remain = deadline.saturating_duration_since(Instant::now());
        if remain.is_zero() {
            return (FirstFrame::Timeout, body);
        }
        match tokio::time::timeout(remain, body.frame()).await {
            Ok(Some(Ok(f))) => {
                if let Some(d) = f.data_ref() {
                    if !d.is_empty() {
                        return (FirstFrame::Got(d.clone()), body);
                    }
                }
            }
            Ok(Some(Err(e))) => return (FirstFrame::FrameErr(e), body),
            Ok(None) => return (FirstFrame::Ended, body),
            Err(_) => return (FirstFrame::Timeout, body),
        }
    }
}

/// 从响应头读总长：206 看 Content-Range 的 `/总长`，200 看 Content-Length；都没有返回 0。
pub(crate) fn total_of<B>(resp: &hyper::Response<B>) -> u64 {
    if let Some(cr) = resp
        .headers()
        .get(http::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        if let Some((_, _, Some(total))) = parse_content_range(cr) {
            return total;
        }
    }
    resp.headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0)
}

/// 非 2xx、或拿 HTML 挑战页糊弄的源不算数（公共镜像常见）。
pub(crate) fn usable<B>(resp: &hyper::Response<B>) -> bool {
    if !resp.status().is_success() {
        return false;
    }
    !resp
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t.to_ascii_lowercase().contains("text/html"))
}

/// 私有仓库的链接把 token 写在查询串里，这种只许走直连，不给镜像。
pub(crate) fn has_token(url: &str) -> bool {
    let Some((_, query)) = url.split_once('?') else {
        return false;
    };
    query.split('&').any(|pair| {
        let key = pair.split('=').next().unwrap_or("").to_ascii_lowercase();
        key.contains("token") || key.contains("sig") || key.contains("expires")
    })
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/first_win.rs"]
mod tests_first_win;
