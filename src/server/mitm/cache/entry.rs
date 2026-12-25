//! 磁盘条目编解码：`[4B 头长][json 头元数据][体]`，缓存层专用；断电安全与容量治理在调用方。

use bytes::Bytes;
use hyper::header::{HeaderName, HeaderValue};

/// 解码后的条目：规范化响应头 + 体（只收 200——写入侧恒 200，状态码不落盘）。
pub(in crate::server::mitm) struct DiskEntry {
    pub headers: Vec<(HeaderName, HeaderValue)>,
    pub body: Bytes,
}

/// 编码单条目；headers 与盘上 json 数组一一对应。
pub(in crate::server::mitm) fn encode(key: &str, headers: &[Vec<String>], body: &[u8]) -> Vec<u8> {
    let header = serde_json::json!({
        "key": key,
        "headers": headers,
    });
    let hbytes = serde_json::to_vec(&header).expect("JSON 序列化不会失败");
    let mut buf = Vec::with_capacity(4 + hbytes.len() + body.len());
    buf.extend_from_slice(&(hbytes.len() as u32).to_be_bytes());
    buf.extend_from_slice(&hbytes);
    buf.extend_from_slice(body);
    buf
}

/// 文件头段解析（共用）：`[4B 头长][json]` 校验长度/截断/溢出；错误文案与 decode 契约一致（文件过短/头部长度溢出/条目截断）。
fn header_bounds(raw: &[u8]) -> Result<std::ops::Range<usize>, &'static str> {
    if raw.len() < 4 {
        return Err("文件过短");
    }
    let hlen = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let end = 4usize.checked_add(hlen).ok_or("头部长度溢出")?;
    if raw.len() < end {
        return Err("条目截断"); // miss 自愈
    }
    Ok(4..end)
}

/// 解码单条目（Bytes 版）：校验长度/截断/元数据/键；正文从原始缓冲切片零拷贝，命中路径少一次大块复制。
pub(in crate::server::mitm) fn decode_bytes(
    raw: Bytes,
    want_key: &str,
) -> Result<DiskEntry, &'static str> {
    let bounds = header_bounds(&raw)?;
    let header: serde_json::Value =
        serde_json::from_slice(&raw[bounds.clone()]).map_err(|_| "元数据损坏")?;
    let headers = parse_headers(&header, want_key)?;
    Ok(DiskEntry {
        headers,
        body: raw.slice(bounds.end..),
    })
}

/// 头 JSON → 规范化响应头；键不符（哈希碰撞）/字段损坏在此拦。
fn parse_headers(
    header: &serde_json::Value,
    want_key: &str,
) -> Result<Vec<(HeaderName, HeaderValue)>, &'static str> {
    if header.get("key").and_then(|k| k.as_str()) != Some(want_key) {
        return Err("哈希碰撞"); // 不服务错页
    }
    let Some(arr) = header.get("headers").and_then(|v| v.as_array()) else {
        return Err("头部字段损坏");
    };
    let mut headers = Vec::with_capacity(arr.len());
    for pair in arr {
        let (Some(k), Some(v)) = (
            pair.get(0).and_then(|x| x.as_str()),
            pair.get(1).and_then(|x| x.as_str()),
        ) else {
            continue;
        };
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_bytes(v.as_bytes()),
        ) {
            headers.push((name, val));
        }
    }
    Ok(headers)
}

/// 只读文件头的 key(url)：索引重建用——只读 4B 头长 + 头 JSON，不把正文读进内存；坏文件返回 None。
pub(in crate::server::mitm) fn key_of_file(path: &std::path::Path) -> Option<String> {
    use std::io::Read as _;
    let mut f = std::fs::File::open(path).ok()?;
    let mut len_buf = [0u8; 4];
    f.read_exact(&mut len_buf).ok()?;
    let hlen = u32::from_be_bytes(len_buf) as usize;
    // 头长上限（防御坏文件；正常头 = url + 响应头字段，远小于此）。
    if hlen == 0 || hlen > 256 * 1024 {
        return None;
    }
    let mut hbuf = vec![0u8; hlen];
    f.read_exact(&mut hbuf).ok()?;
    let header: serde_json::Value = serde_json::from_slice(&hbuf).ok()?;
    header.get("key")?.as_str().map(str::to_string)
}
