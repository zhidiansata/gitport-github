//! 嗅探 GitHub 风控页并通过换 IP 化解。
use super::switchboard::get_direct;
use super::{PeekRaw, UpstreamInfo};
use crate::pool;
use crate::server::upstream::BoxBody;
use crate::util::{lock, LogFn};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// 风控日志限频：同 host 30s 一条。
static LAST_GIVEUP: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();

fn giveup_logged_recently(host: &str) -> bool {
    let map = LAST_GIVEUP.get_or_init(|| Mutex::new(HashMap::new()));
    let mut g = lock(map);
    let now = Instant::now();
    g.retain(|_, t| now - *t < Duration::from_secs(30));
    g.insert(host.to_string(), now).is_some()
}

/// 解压前 4KB 以识别风控页。
async fn is_gh_block_page(resp: &mut hyper::Response<BoxBody>) -> bool {
    let ct = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();
    if !ct.contains("text/html") {
        return false;
    }
    let enc = resp
        .headers()
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !enc.is_empty()
        && !matches!(enc.as_str(), "identity" | "gzip" | "br" | "zstd" | "deflate")
    {
        return false;
    }
    let compressed = !enc.is_empty() && enc != "identity";
    let mut raw: Vec<Bytes> = Vec::new();
    let mut comp: Vec<u8> = Vec::new();
    let mut plain: Vec<u8> = Vec::new();
    let body = resp.body_mut();
    while plain.len() < 4096 && raw.len() < 8 {
        match http_body_util::BodyExt::frame(body).await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if compressed {
                        comp.extend_from_slice(&data);
                        plain = decompress_partial(&comp, &enc, 8192);
                    } else {
                        plain.extend_from_slice(&data);
                    }
                    raw.push(data);
                    if compressed && comp.len() > 128 * 1024 {
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    if raw.is_empty() {
        return false;
    }
    resp.extensions_mut().insert(PeekRaw(raw));
    if plain.is_empty() {
        return false;
    }
    let chunk = String::from_utf8_lossy(&plain[..plain.len().min(4096)]).to_lowercase();
    // 400 只认 GitHub 风控文案，通用 400 不换 IP。
    chunk.contains("has been restricted") || chunk.contains("whoa there")
}

/// 风控重试上限 24 次。
const DEFUSE_MAX_TRIES: usize = 24;

/// 按编码解压前 max 字节，未知编码原样截取。
pub(super) fn decompress_partial(data: &[u8], enc: &str, max: usize) -> Vec<u8> {
    use std::io::Read;
    let mut out = Vec::new();
    match enc {
        "gzip" => {
            let _ = flate2::read::GzDecoder::new(data)
                .take(max as u64)
                .read_to_end(&mut out);
        }
        "br" => {
            let dec = brotli_decompressor::Decompressor::new(data, 4096);
            let _ = dec.take(max as u64).read_to_end(&mut out);
        }
        "zstd" => {
            let dec = match ruzstd::decoding::StreamingDecoder::new(std::io::Cursor::new(data)) {
                Ok(d) => d,
                Err(_) => return out,
            };
            let _ = dec.take(max as u64).read_to_end(&mut out);
        }
        "deflate" => {
            // deflate 先按 zlib 解，失败再试裸 deflate。
            let _ = flate2::read::ZlibDecoder::new(data)
                .take(max as u64)
                .read_to_end(&mut out);
            if out.is_empty() {
                let _ = flate2::read::DeflateDecoder::new(data)
                    .take(max as u64)
                    .read_to_end(&mut out);
            }
        }
        _ => out.extend_from_slice(&data[..data.len().min(max)]),
    }
    out
}

pub(super) async fn gh_defuse(
    log: &LogFn,
    host: &str,
    info: &UpstreamInfo,
    out: &hyper::Request<BoxBody>,
    body: &Option<Bytes>,
) -> Result<hyper::Response<BoxBody>, String> {
    let mut resp = get_direct(log, out, host, info, body).await?;
    let mut tried = 0; // 已重试候选数（仅日志）
    let mut seen: Vec<String> = Vec::new(); // 本轮已试 IP（仅日志链）
    loop {
        if !is_gh_block_page(&mut resp).await {
            return Ok(resp);
        }
        // 仅处理受管 GitHub 域，归属为空说明内部异常，直接报错。
        let (ip, id) = crate::util::lock(info).clone();
        if ip.is_empty() {
            return Err("内部状态异常: 上游归属未回填".to_string());
        }
        pool::note_failure(host, &ip, Some(id)).await; // 三清：摘命中风控页的通道 + 清游标 + 延迟沉底
        tried += 1;
        seen.push(ip.to_string());
        // 正常分支最多重试 DEFUSE_MAX_TRIES 次。
        if tried >= DEFUSE_MAX_TRIES {
            // 这是 GitHub 对出口 IP 的验证，不是程序故障。
            if !giveup_logged_recently(host) {
                (log)(&format!(
                    "[MITM] {host} 连换 {tried} 个 IP({}) 都是 GitHub 风控页, 原样返回该请求(后台请求页面未必看得见)",
                    seen.join("→")
                ));
            }
            return Ok(resp);
        }
        // 静默重试，换 IP 由拨号日志记录。
        resp = get_direct(log, out, host, info, body).await?;
    }
}

#[cfg(test)]
#[path = "../../tests/server/mitm/defuse.rs"]
mod tests;
