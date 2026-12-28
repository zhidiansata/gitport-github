//! 分片拉取器：按 URL 拉取完整内容，纯拉取不查缓存、不落盘。
use crate::server::upstream::{self, BoxBody, Incoming};
use crate::util::LogFn;
use bytes::Bytes;
use http::StatusCode;

/// 分段粒度。
const SEGMENT_BYTES: u64 = 128 * 1024;
const HEAD_STALL_SECS: u64 = 30;
const BODY_STALL_SECS: u64 = 30;

/// 段数为剩余字节除以粒度向上取整。
fn strand_count(remaining: u64) -> u64 {
    remaining.div_ceil(SEGMENT_BYTES)
}

/// 分片整包交付，失败记录日志并返回 502。
pub(in crate::server::mitm) async fn deliver(
    log: &LogFn,
    req: &hyper::Request<Incoming>,
    host: &str,
    path: &str,
) -> Result<
    (axum::response::Response<BoxBody>, &'static str),
    axum::response::Response<BoxBody>,
> {
    let url = format!("https://{host}{path}");
    let referer = req
        .headers()
        .get("referer")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let conds: Vec<(&'static str, String)> = ["if-none-match", "if-modified-since"]
        .iter()
        .filter_map(|c| {
            req.headers()
                .get(*c)
                .and_then(|v| v.to_str().ok())
                .map(|v| (*c, v.to_string()))
        })
        .collect();
    let pulled = async {
        let (up, _fresh) = crate::pool::get_or_build(host, log).await?;
        fetch_bytes(&up, host, log, &url, referer.as_deref(), &conds).await
    }
    .await;
    match pulled {
        Ok((st, hdrs, body)) => Ok((
            super::cache::response_from_strings(st, &hdrs, body),
            "shard",
        )),
        Err(e) => {
            (log)(&format!("[分片] {host}{path} 拉取放弃({e})"));
            Err(super::plain_502())
        }
    }
}

/// 整包 GET 拉取，头与体各 30s 停滞界限。
pub(in crate::server::mitm) async fn pull_whole_plain(
    up: crate::pool::ledger::H2Upstream,
    url: &str,
    host: &str,
    log: &LogFn,
) -> Result<(u16, Vec<Vec<String>>, Bytes), String> {
    // 请求与响应观察共用同一编码。
    let accept = background_accept(host);
    // 构造整包请求，按域名压缩标记申请编码。
    let mut b = hyper::Request::builder()
        .uri(url)
        .header("accept", "*/*")
        .header("user-agent", upstream::BROWSER_UA);
    if let Some(enc) = accept.as_deref() {
        b = b.header("accept-encoding", enc);
    }
    let req = b
        .body(upstream::empty_body())
        .map_err(|e| format!("请求构造失败({e})"))?;
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(HEAD_STALL_SECS),
        upstream::h2_send(&up, &req, &None::<Bytes>),
    )
    .await
    .map_err(|_| format!("{HEAD_STALL_SECS}s 不发响应头, 判装死"))??;
    let (parts, body) = resp.into_parts();
    upstream::observe(host, accept.as_deref(), &parts.headers, log);
    let collected = collect_stall_bounded(body, std::time::Duration::from_secs(BODY_STALL_SECS))
        .await
        .map_err(|e| format!("收体失败({e})"))?;
    let hdrs: Vec<Vec<String>> = super::snapshot_headers(&parts.headers, &[]);
    Ok((parts.status.as_u16(), hdrs, collected))
}

/// 按域名压缩标记申请后台编码，未知时发送全部常见编码。
fn background_accept(host: &str) -> Option<String> {
    crate::settings::encoding_of(host).accept_value(true, true, true, true)
}

/// 整单拉取：初片探大小，再按需开段合并。
pub(in crate::server::mitm) async fn fetch_bytes(
    up: &crate::pool::ledger::H2Upstream,
    host: &str,
    log: &LogFn,
    url: &str,
    referer: Option<&str>,
    conds: &[(&'static str, String)],
) -> Result<(u16, Vec<Vec<String>>, Bytes), String> {
    // 初片请求与响应观察共用同一编码。
    let accept = background_accept(host);
    // 初片请求申请首段 Range，防盗链域带 Referer。
    let req2 = range_request(
        url,
        0,
        SEGMENT_BYTES - 1,
        accept.as_deref(),
        referer,
        conds,
    )?;
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(HEAD_STALL_SECS),
        upstream::h2_send(up, &req2, &None::<Bytes>),
    )
    .await
    .map_err(|_| format!("{HEAD_STALL_SECS}s 不发响应头, 判装死"))??;
    let (parts, body) = resp.into_parts();
    upstream::observe(
        host,
        accept.as_deref(),
        &parts.headers,
        log,
    );

    // 304 条件请求命中，直接返回空体。
    if parts.status == StatusCode::NOT_MODIFIED {
        let hdrs = replay_headers(&parts.headers, 0);
        return Ok((StatusCode::NOT_MODIFIED.as_u16(), hdrs, Bytes::new()));
    }
    // 206 由响应头得到总大小并分流。
    if parts.status == StatusCode::PARTIAL_CONTENT {
        let (seg_end, total) = parts
            .headers
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(upstream::parse_content_range)
            .filter(|(s, _, _)| *s == 0)
            .and_then(|(_, e, t)| t.map(|t| (e, t)))
            .ok_or_else(|| "content-range 不可读".to_string())?;
        if total <= SEGMENT_BYTES {
            // 小文件收完初片即完成。
            let first = collect_stall_bounded(body, std::time::Duration::from_secs(BODY_STALL_SECS))
                .await
                .map_err(|e| format!("初片收体失败({e})"))?;
            if first.len() as u64 != seg_end + 1 {
                return Err(format!(
                    "初片长度不符(要 {}, 得 {})",
                    seg_end + 1,
                    first.len()
                ));
            }
            let hdrs = replay_headers(&parts.headers, first.len());
            return Ok((StatusCode::OK.as_u16(), hdrs, first));
        }
        // 大文件立即并发开段，初片继续作为 1 号分片。
        let remaining = total - SEGMENT_BYTES;
        let strands = strand_count(remaining);
        let enc = parts
            .headers
            .get("content-encoding")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let mut futs = Vec::with_capacity(strands as usize);
        let mut offset = SEGMENT_BYTES;
        for _ in 0..strands {
            let end = (offset + remaining.div_ceil(strands)).min(total) - 1;
            let (a, b) = (offset, end);
            offset = end + 1;
            futs.push(pull_range(
                up,
                url,
                a,
                b,
                total,
                enc.as_deref(),
                referer,
            ));
        }
        // 全部收完才拼接，任一段失败则整单失败。
        let (first_res, strand_res) = tokio::join!(
            collect_stall_bounded(body, std::time::Duration::from_secs(BODY_STALL_SECS)),
            futures_util::future::join_all(futs)
        );
        let first = first_res.map_err(|e| format!("初片收体失败({e})"))?;
        if first.len() as u64 != seg_end + 1 {
            return Err(format!(
                "初片长度不符(要 {}, 得 {})",
                seg_end + 1,
                first.len()
            ));
        }
        let mut segs = vec![(0u64, first.to_vec())];
        for r in strand_res {
            match r {
                Ok(seg) => segs.push(seg),
                Err(e) => return Err(e),
            }
        }
        let full = assemble(segs, total)?;
        let hdrs = replay_headers(&parts.headers, full.len());
        return Ok((StatusCode::OK.as_u16(), hdrs, Bytes::from(full)));
    }
    // 其他状态码原样收体返回。
    let collected = collect_stall_bounded(body, std::time::Duration::from_secs(BODY_STALL_SECS))
        .await
        .map_err(|e| format!("收体失败({e})"))?;
    let hdrs: Vec<Vec<String>> = super::snapshot_headers(&parts.headers, &[]);
    Ok((parts.status.as_u16(), hdrs, collected))
}

/// 逐帧收体，只设单帧停滞超时。
pub(in crate::server::mitm) async fn collect_stall_bounded(
    mut body: BoxBody,
    stall: std::time::Duration,
) -> Result<Bytes, String> {
    let mut out = Vec::new();
    loop {
        match tokio::time::timeout(stall, http_body_util::BodyExt::frame(&mut body)).await {
            Ok(Some(Ok(frame))) => {
                if let Ok(d) = frame.into_data() {
                    out.extend_from_slice(&d);
                }
            }
            Ok(Some(Err(e))) => return Err(e.to_string()),
            Ok(None) => return Ok(Bytes::from(out)),
            Err(_) => return Err(format!("体停滞超 {stall:?} 零帧, 判装死")),
        }
    }
}

/// 剥掉分段响应头并补全文件长度。
fn replay_headers(map: &hyper::HeaderMap, body_len: usize) -> Vec<Vec<String>> {
    let mut out = super::snapshot_headers(map, &["content-range", "content-length"]);
    out.push(vec!["content-length".to_string(), body_len.to_string()]);
    out
}

/// 构造统一 Range GET，全程使用同一编码。
fn range_request(
    url: &str,
    a: u64,
    b: u64,
    enc: Option<&str>,
    referer: Option<&str>,
    conds: &[(&'static str, String)],
) -> Result<hyper::Request<BoxBody>, String> {
    let mut extra: Vec<(&'static str, hyper::header::HeaderValue)> = vec![(
        "accept",
        hyper::header::HeaderValue::from_static("*/*"),
    )];
    if let Some(enc) = enc {
        let value = hyper::header::HeaderValue::from_str(enc)
            .map_err(|e| format!("段压缩头构造失败: {e}"))?;
        extra.push(("accept-encoding", value));
    }
    for (k, v) in conds {
        let value = hyper::header::HeaderValue::from_str(v)
            .map_err(|e| format!("条件头 {k} 构造失败: {e}"))?;
        extra.push((*k, value));
    }
    if let Some(r) = referer {
        extra.push((
            "referer",
            hyper::header::HeaderValue::from_str(r)
                .map_err(|e| format!("referer 头构造失败: {e}"))?,
        ));
    }
    // Range GET 带浏览器 UA 和 extra 头，使用绝对 URL。
    let mut req = hyper::Request::builder()
        .method(http::Method::GET)
        .uri(url)
        .header(hyper::header::USER_AGENT, upstream::BROWSER_UA)
        .header(hyper::header::RANGE, format!("bytes={a}-{b}"));
    for (name, value) in extra {
        req = req.header(name, value);
    }
    req.body(upstream::empty_body())
        .map_err(|e| format!("请求构造失败({e})"))
}

/// 单段拉取一次，失败即放弃整批。
async fn pull_range(
    up: &crate::pool::ledger::H2Upstream,
    url: &str,
    a: u64,
    b: u64,
    total: u64,
    anchor_enc: Option<&str>,
    referer: Option<&str>,
) -> Result<(u64, Vec<u8>), String> {
    // 续段沿用初片实际编码。
    let req = range_request(url, a, b, anchor_enc, referer, &[])?;
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(HEAD_STALL_SECS),
        upstream::h2_send(up, &req, &None::<Bytes>),
    )
    .await
    .map_err(|_| format!("段{a}-{b}: {HEAD_STALL_SECS}s 不发响应头, 判装死"))??;
    let (parts, body) = resp.into_parts();
    // 校验段响应为 206 且定位、总长与编码一致。
    if parts.status != StatusCode::PARTIAL_CONTENT {
        return Err(format!(
            "段{a}-{b}: 上游 {}, 未按分段交付",
            parts.status.as_u16()
        ));
    }
    let cr = parts
        .headers
        .get("content-range")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some((got_a, got_b, got_total)) = upstream::parse_content_range(cr) else {
        return Err(format!("段{a}-{b}: content-range 总长不可读: {cr:?}"));
    };
    if got_a != a || got_b != b {
        return Err(format!(
            "段{a}-{b}: 段定位漂移: 期望 bytes {a}-{b}/, 实得 {cr:?}"
        ));
    }
    if got_total != Some(total) {
        return Err(format!(
            "段{a}-{b}: 总长漂移: 初片 {total}, 本段 {}",
            got_total
                .map(|t| t.to_string())
                .unwrap_or_else(|| "*".into())
        ));
    }
    let enc = parts
        .headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if enc.as_deref() != anchor_enc {
        return Err(format!(
            "段{a}-{b}: 压缩方式漂移: 初片 {anchor_enc:?}, 本段 {enc:?}"
        ));
    }
    let data = collect_stall_bounded(body, std::time::Duration::from_secs(BODY_STALL_SECS))
        .await
        .map_err(|e| format!("段{a}-{b}: 段收体失败({e})"))?;
    if data.len() as u64 != b - a + 1 {
        return Err(format!(
            "段{a}-{b}: 段长不符: 期望 {}, 实得 {}",
            b - a + 1,
            data.len()
        ));
    }
    Ok((a, data.to_vec()))
}

/// 校验并拼装乱序分段，缺口、重叠或总长不符返回 Err。
fn assemble(mut segments: Vec<(u64, Vec<u8>)>, expected_total: u64) -> Result<Vec<u8>, String> {
    segments.sort_by_key(|(s, _)| *s);
    let mut pos = 0u64;
    let mut out = Vec::with_capacity(expected_total.min(u64::from(u32::MAX)) as usize);
    for (start, data) in segments {
        if start != pos {
            return Err(format!(
                "分片不连续: 期望起点 {pos}, 实得 {start} (缺口 {}, 重叠 {})",
                start.saturating_sub(pos),
                pos.saturating_sub(start)
            ));
        }
        pos += data.len() as u64;
        out.extend_from_slice(&data);
    }
    if pos != expected_total {
        return Err(format!("拼装总长 {pos} ≠ 标称 {expected_total}"));
    }
    Ok(out)
}

#[cfg(test)]
#[path = "../../tests/server/mitm/cache/shard_fetch_tests.rs"]
mod shard_fetch_tests;

#[cfg(test)]
#[path = "../../tests/server/mitm/cache/merge_tests.rs"]
mod assemble_tests;
