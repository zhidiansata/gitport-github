//! 流子任务：在来源的常驻 h2 上发 Range、206 校验、逐帧写盘、记时间轴。
//! 请求头构造复用主程序现成配置。
use super::coverage::Span;
use super::worker::{host_of, MirrorConn};
use super::Shared;
use crate::server::upstream::{h2_request_head, empty_body, BROWSER_UA};
use crate::util::{lock, LogFn};
use http::header::{
    ACCEPT_ENCODING, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_RANGE, LOCATION, RANGE, USER_AGENT,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const HEAD_BUDGET: Duration = Duration::from_secs(2);
// 切片阶段单流帧间静默判定：镜像一次只伺候少数流、其余排队，2s 会把排队的健康流误杀。
const FRAME_BUDGET: Duration = Duration::from_secs(6);

pub struct StreamCtrl {
    pub alive: AtomicBool,
    pub cur_end: AtomicU64,
    // 发送端把手：掐流时对它 send_reset，等待立刻返回、对端停止发送。
    pub send: Mutex<Option<::h2::SendStream<bytes::Bytes>>>,
    // 流任务句柄：掐流后等它真正退出，再取缺口快照。
    pub task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl StreamCtrl {
    pub fn new(end: u64) -> Arc<Self> {
        Arc::new(Self {
            alive: AtomicBool::new(true),
            cur_end: AtomicU64::new(end),
            send: Mutex::new(None),
            task: Mutex::new(None),
        })
    }
}

/// 在一条 h2 连接上发 Range GET，返回头与响应流（重定向由调用方跟跳）。
/// slot：这条流的控制块；发送端在等响应头之前先存进去，掐流时才有把手。
pub async fn open_range(
    conn: &MirrorConn,
    url: &str,
    first: u64,
    last: u64,
    budget: std::time::Duration,
    slot: &Mutex<Option<::h2::SendStream<bytes::Bytes>>>,
) -> Result<(http::response::Parts, ::h2::RecvStream), String> {
    let out = http::Request::builder()
        .method(http::Method::GET)
        .uri(url)
        .header(USER_AGENT, BROWSER_UA)
        .header(ACCEPT_ENCODING, "identity")
        .header(RANGE, format!("bytes={first}-{last}"))
        .body(empty_body())
        .map_err(|e| format!("请求构造失败: {e}"))?;
    let req = h2_request_head(&out)?;
    let mut send = conn
        .send
        .clone()
        .ready()
        .await
        .map_err(|e| format!("h2 流配额: {e}"))?;
    let (resp_fut, send_stream) = send
        .send_request(req, true)
        .map_err(|e| format!("h2 发送: {e}"))?;
    *lock(slot) = Some(send_stream);
    let resp = tokio::time::timeout(budget, resp_fut)
        .await
        .map_err(|_| "响应预算超时".to_string())?
        .map_err(|e| format!("h2 响应: {e}"))?;
    Ok(resp.into_parts())
}

/// Content-Disposition 里的文件名。
pub fn disposition_name(s: &str) -> String {
    let mut name = String::new();
    for part in s.split(';') {
        let p = part.trim();
        if let Some(v) = p.strip_prefix("filename*=UTF-8''") {
            name = percent_encoding::percent_decode_str(v.trim())
                .decode_utf8_lossy()
                .to_string();
            break;
        }
        if p.to_ascii_lowercase().starts_with("filename=") {
            name = p[9..].trim().trim_matches('"').to_string();
        }
    }
    name.replace(['\\', '/', ':'], "_")
}

/// 相对 Location 转绝对 URL（支持 /开头、无斜杠相对、//协议相对、?查询、#锚点）。
pub fn resolve_location(base: &str, loc: &str) -> String {
    if loc.starts_with("http://") || loc.starts_with("https://") {
        return loc.to_string();
    }
    if loc.starts_with('?') {
        let base = base.split('#').next().unwrap_or(base);
        let base = base.split('?').next().unwrap_or(base);
        return format!("{base}{loc}");
    }
    if loc.starts_with('#') {
        let base = base.split('#').next().unwrap_or(base);
        return format!("{base}{loc}");
    }
    let scheme = base.split_once("://").map(|(s, _)| s).unwrap_or("https");
    if let Some(rest) = loc.strip_prefix("//") {
        // 协议相对：继承当前 scheme。
        return format!("{scheme}://{rest}");
    }
    let host = host_of(base).unwrap_or_default();
    if loc.starts_with('/') {
        format!("{scheme}://{host}{loc}")
    } else {
        let path = base.split_once("://").map(|(_, r)| r).unwrap_or(base)
            .split_once('/').map(|(_, p)| p).unwrap_or("");
        // 相对拼接：目录必须带 "/"（子路径下漏它就是 hosta/file 这种坏地址），根路径下目录为空不出双斜杠。
        let base_dir = path.rsplit_once('/').map(|(d, _)| d).unwrap_or("");
        let dir = if base_dir.is_empty() {
            String::new()
        } else {
            format!("/{base_dir}")
        };
        format!("{scheme}://{host}{dir}/{loc}")
    }
}

pub fn header_str<'a>(parts: &'a http::response::Parts, name: &'static http::header::HeaderName) -> &'a str {
    parts.headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or("")
}

pub fn is_206(parts: &http::response::Parts) -> bool { parts.status.as_u16() == 206 }
pub fn is_redirect(parts: &http::response::Parts) -> bool {
    let s = parts.status.as_u16();
    (300..400).contains(&s)
}

/// 两个 URL 是否同源：scheme + authority（域名+端口，缺省端口按协议补 443/80），忽略大小写。
/// 任一地址解析不出 scheme 或主机都判不同源。
pub fn same_origin(a: &str, b: &str) -> bool {
    fn origin(u: &str) -> Option<(String, String, String)> {
        let (scheme, rest) = u.split_once("://")?;
        if scheme.is_empty() {
            return None;
        }
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let authority = authority.rsplit_once('@').map(|(_, h)| h).unwrap_or(authority);
        if authority.is_empty() {
            return None;
        }
        let scheme = scheme.to_ascii_lowercase();
        let default_port = match scheme.as_str() {
            "https" => "443",
            "http" => "80",
            _ => "",
        };
        let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
            let (h, after) = rest.split_once(']')?;
            let port = after
                .strip_prefix(':')
                .filter(|p| !p.is_empty())
                .unwrap_or(default_port);
            (format!("[{h}]"), port.to_string())
        } else {
            match authority.rsplit_once(':') {
                Some((h, p)) if !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
                    (h.to_string(), p.to_string())
                }
                _ => (authority.to_string(), default_port.to_string()),
            }
        };
        if host.is_empty() {
            return None;
        }
        Some((scheme, host.to_ascii_lowercase(), port))
    }
    match (origin(a), origin(b)) {
        (Some(x), Some(y)) => x == y,
        _ => false,
    }
}
pub fn location(parts: &http::response::Parts) -> Option<&str> {
    parts.headers.get(LOCATION).and_then(|v| v.to_str().ok())
}
pub fn has_content_encoding(parts: &http::response::Parts) -> bool {
    parts.headers.contains_key(CONTENT_ENCODING)
}
pub fn content_range(parts: &http::response::Parts) -> &str { header_str(parts, &CONTENT_RANGE) }
pub fn disposition(parts: &http::response::Parts) -> &str { header_str(parts, &CONTENT_DISPOSITION) }

/// 起一个流子任务：在来源的常驻通道上开这片区间的 Range 流，地址取通道自带的那个。
#[allow(clippy::too_many_arguments)]
pub fn spawn_stream(
    conn: MirrorConn,
    sp: Span,
    ctrl: Arc<StreamCtrl>,
    cov: Shared,
    points: Option<Arc<Mutex<Vec<(u64, u64)>>>>,
    t0: Instant,
    log: LogFn,
    label: String,
) {
    let task_ctrl = ctrl.clone();
    let handle = tokio::spawn(async move {
        if let Err(e) =
            stream_task(conn, sp, &task_ctrl, &cov, points.as_deref(), t0, &log).await
        {
            // 死流必须注销（swap 取旧值）：主动掐掉的（旧值 false）不刷日志，真失败的照常留痕。
            let was_alive = task_ctrl.alive.swap(false, Ordering::Relaxed);
            if was_alive {
                (log)(&format!("[流] {label} ❌ {e}, 只摘这条流"));
            }
        }
    });
    *lock(&ctrl.task) = Some(handle);
}

/// 一片一流：在常驻 h2 上开 Range 流，逐帧写盘；掐流/缩片由 ctrl 原子控制，不重派。
/// 重定向已在 worker 探路阶段跟完，这里直接用传入连接的最终地址。
async fn stream_task(
    conn: MirrorConn,
    sp: Span,
    ctrl: &StreamCtrl,
    cov: &Shared,
    points: Option<&Mutex<Vec<(u64, u64)>>>,
    t0: Instant,
    _log: &LogFn,
) -> Result<(), String> {
    let mut written = {
        let g = lock(cov);
        g.have_from(sp.start, sp.end)
    };
    let end = ctrl.cur_end.load(Ordering::Relaxed).min(sp.end);
    if sp.start + written >= end {
        return Ok(());
    }
    let req_start = sp.start + written;
    let mut cur_url = conn.url.clone();
    let mut hops = 0usize;
    let (parts, mut recv) = loop {
        let (parts, recv) = open_range(
            &conn,
            &cur_url,
            req_start,
            end - 1,
            HEAD_BUDGET,
            &ctrl.send,
        )
        .await?;
        if is_206(&parts) {
            break (parts, recv);
        }
        let status = parts.status.as_u16();
        if is_redirect(&parts) {
            let Some(loc) = location(&parts) else {
                return Err(format!("status={status} 跳转缺 Location"));
            };
            if loc.is_empty() {
                return Err(format!("status={status} 跳转缺 Location"));
            }
            let next = resolve_location(&cur_url, loc);
            if !same_origin(&cur_url, &next) {
                return Err(format!(
                    "status={status} 跨 host 跳转不跟: 目标 {}",
                    host_of(&next).as_deref().unwrap_or("?")
                ));
            }
            drop(recv);
            hops += 1;
            if hops > 6 {
                return Err("跳转超过 6 跳".to_string());
            }
            cur_url = next;
            continue;
        }
        return Err(format!("期望 206 实得 {status}"));
    };
    if has_content_encoding(&parts) {
        return Err("206 区间响应带 Content-Encoding".to_string());
    }
    let (got_start, _, _) = crate::server::upstream::parse_content_range(content_range(&parts))
        .ok_or_else(|| "206 缺 Content-Range".to_string())?;
    if got_start != sp.start + written {
        return Err(format!(
            "206 起点不符: 得 {got_start}, 期望 {}",
            sp.start + written
        ));
    }
    loop {
        if !ctrl.alive.load(Ordering::Relaxed) {
            return Ok(());
        }
        let end = ctrl.cur_end.load(Ordering::Relaxed).min(sp.end);
        let have = sp.start + written;
        if have >= end {
            return Ok(());
        }
        let chunk = match tokio::time::timeout(FRAME_BUDGET, recv.data()).await {
            Ok(Some(Ok(b))) => b,
            Ok(Some(Err(e))) => return Err(format!("读流失败: {e}")),
            Ok(None) => return Err("流提前结束".to_string()),
            Err(_) => return Err(format!("静默超预算 {:?}", FRAME_BUDGET)),
        };
        if chunk.is_empty() {
            continue;
        }
        let _ = recv.flow_control().release_capacity(chunk.len());
        let take = (end - have).min(chunk.len() as u64) as usize;
        let newly = {
            let mut g = lock(cov);
            g.write_at(have, &chunk[..take])
                .map_err(|e| format!("写盘: {e}"))?
        };
        written += take as u64;
        if let Some(p) = points {
            let mut v = lock(p);
            let ms = t0.elapsed().as_millis() as u64;
            let total = v.last().map(|x| x.1).unwrap_or(0) + newly;
            v.push((ms, total));
            if v.len() > 256 {
                v.remove(0);
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download/channel.rs"]
mod tests;
