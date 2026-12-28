//! 代理服务：CONNECT 隧道与明文 HTTP 转发。


pub mod mitm;
pub mod upstream;

use crate::certgen::Authority;
use crate::config::{self, HEAD_TIMEOUT_SECS};
use crate::pool;
use crate::robot::hands::Dialed;
use crate::util::LogFn;
use std::io::Cursor;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::either::Either;
use tokio_util::sync::CancellationToken;

pub struct ProxyServer {
    pub log: LogFn,
    pub authority: Option<Arc<Authority>>,
}

/// 代理运行状态。
static RUNNING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn running() -> bool {
    RUNNING.load(std::sync::atomic::Ordering::Relaxed)
}

fn set_running(v: bool) {
    RUNNING.store(v, std::sync::atomic::Ordering::Relaxed);
}

static PROXY_CTX: std::sync::Mutex<Option<CancellationToken>> = std::sync::Mutex::new(None);
static PROXY_JOIN: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>> =
    std::sync::Mutex::new(None);

pub fn start_proxy_with(
    rt: &tokio::runtime::Runtime,
    srv: Arc<ProxyServer>,
    port: u16,
) -> Result<(), String> {
    rt.handle().block_on(async {
        let ln = TcpListener::bind(("127.0.0.1", port))
            .await
            .map_err(|e| format!("端口 {port} 绑定失败(被占用?): {e}"))?;
        let ctx = CancellationToken::new();
        let join = tokio::spawn(serve(srv, ln, ctx.clone()));
        *PROXY_CTX.lock().unwrap() = Some(ctx);
        *PROXY_JOIN.lock().unwrap() = Some(join);
        Ok(())
    })
}

pub fn stop_proxy(rt: &tokio::runtime::Runtime) {
    rt.handle().block_on(async {
        let ctx = PROXY_CTX.lock().unwrap().take();
        if let Some(c) = ctx {
            c.cancel();
        }
        let join = PROXY_JOIN.lock().unwrap().take();
        if let Some(j) = join {
            let _ = j.await;
        }
    });
}

pub async fn serve(srv: Arc<ProxyServer>, ln: TcpListener, ctx: CancellationToken) {
    // 启动成功不打印日志。
    set_running(true);
    // 退出时记录日志并清除运行标志。
    let stop = |srv: &Arc<ProxyServer>| {
        (srv.log)("代理已停止");
        set_running(false);
    };
    // 每连接占一个许可，限制并发。
    let gate = Arc::new(tokio::sync::Semaphore::new(config::PROXY_MAX_CONNS));
    loop {
        let permit = tokio::select! {
            _ = ctx.cancelled() => {
                stop(&srv);
                return;
            }
            p = gate.clone().acquire_owned() => match p {
                Ok(p) => p,
                Err(_) => return,
            },
        };
        let (conn, _) = tokio::select! {
            _ = ctx.cancelled() => {
                stop(&srv);
                return;
            }
            r = ln.accept() => match r {
                Ok(c) => c,
                Err(_) => {
                    if ctx.is_cancelled() {
                        stop(&srv);
                        return;
                    }
                    // 持续错误时休眠 100ms 再试。
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        let srv = srv.clone();
        let cancel = ctx.clone();
        tokio::spawn(async move {
            let _permit = permit; // 连接存活期占坑，drop 归还
            // 取消时关闭 socket 并停止隧道。
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = srv.handle(conn, cancel.clone()) => {}
            }
        });
    }
}

impl ProxyServer {
    async fn handle(&self, mut client: TcpStream, cancel: CancellationToken) {
        let _ = client.set_nodelay(true);
        // 读头失败按连接关闭处理。
        let Ok(head) = read_head(&mut client).await else {
            return;
        };
        // 空行后的字节须原样续传。
        let Some(end) = find_head_end(&head) else {
            return; // 头块不完整：直接断开
        };
        let Some(idx) = find_crlf(&head[..end]) else {
            return;
        };
        let line = String::from_utf8_lossy(&head[..idx]).to_string();
        let headers = &head[(idx + 2).min(end)..end];
        let body_prefix = &head[end + 4..];
        let mut parts = line.splitn(3, ' ');
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        if method == "CONNECT" {
            self.handle_connect(client, &target, cancel, body_prefix.to_vec())
                .await;
        } else {
            self.handle_http(client, &method, &target, headers, body_prefix, cancel)
                .await;
        }
    }

    async fn handle_connect(
        &self,
        client: TcpStream,
        target: &str,
        cancel: CancellationToken,
        body_prefix: Vec<u8>,
    ) {
        // 先交付读头时多读的体首段。
        let (rd, wr) = client.into_split();
        let mut client = tokio::io::join(Cursor::new(body_prefix).chain(rd), wr);
        let (host, port) = split_target(target, 443);
        // 非受管域仅允许 443 隧道，其余返回 502。
        if !crate::robot::route::is_managed(&host) && port != 443 {
            (self.log)(&format!(
                "[拒绝] {host}:{port} 非受管域名且非 443, 不做开放转发(仅加速 GitHub 系与 https 镜像隧道)"
            ));
            deny(&mut client, DENY_502).await;
            return;
        }
        // 仅 443 走 MITM，其余走 TCP 隧道。
        if port == 443 && mitm::mitm_scope(self.authority.as_ref(), &host) {
            mitm::handle_connect_mitm(self, client, &host).await;
            return;
        }
        let (mut upstream, ip) = match connect_upstream(&host, port).await {
            Ok(v) => v,
            Err(why) => {
                reject(&mut client, &self.log, &host, &why).await;
                return;
            }
        };
        if client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .is_err()
        {
            return;
        }
        if mitm::quiet::first_time("connect", &host) {
            (self.log)(&format!("[CONNECT] {host} via {ip} -> 200已发, 开始转发"));
        }

        let (sent, recv) = bidir_copy(
            &mut client,
            &mut upstream,
            Some(std::time::Duration::from_secs(
                config::TUNNEL_FIRST_BYTE_TIMEOUT_SECS,
            )),
            cancel,
        )
        .await;
        // 字节日志每 host 只留首条。
        if mitm::quiet::first_time("tunnel-bytes", &host) {
            (self.log)(&format!("[隧道] {host} via {ip}: ↑{sent} ↓{recv}B"));
        }

        if crate::robot::route::is_managed(&host) && ip != "system-dns" && sent > 0 {
            if recv > 0 {
                pool::cursor_note(&host, &ip);
            } else {
                pool::note_failure(&host, &ip, None).await;
            }
            if recv == 0 {
                // 透传不猜风控响应。
                (self.log)(&format!(
                    "[串发] {host} 客户端已握手但没收到回包, 换下一个 IP"
                ));
            }
        }
    }

    async fn handle_http(
        &self,
        mut client: TcpStream,
        method: &str,
        target: &str,
        headers: &[u8],
        body_prefix: &[u8],
        cancel: CancellationToken,
    ) {
        let Some(rest_target) = target.strip_prefix("http://") else {
            deny(&mut client, DENY_400).await;
            return;
        };
        let (authority, path) = match rest_target.find('/') {
            Some(i) => (&rest_target[..i], &rest_target[i..]),
            None => (rest_target, "/"),
        };
        let (host, port) = split_target(authority, 80);
        if host.is_empty() {
            deny(&mut client, DENY_400).await;
            return;
        }
        // 非受管明文目标一律返回 502。
        if !crate::robot::route::is_managed(&host) {
            (self.log)(&format!(
                "[拒绝] {host} 非受管域名, 不做开放转发(仅加速 GitHub 系)"
            ));
            deny(&mut client, DENY_502).await;
            return;
        }
        // 不支持分块请求体，返回 501。
        if headers_have_chunked(headers) {
            (self.log)(&format!("[拒绝] {host} 明文 HTTP 分块请求体不支持, 回 501"));
            deny(&mut client, DENY_501).await;
            return;
        }
        let (mut upstream, ip) = match connect_upstream(&host, port).await {
            Ok(v) => v,
            Err(why) => {
                reject(&mut client, &self.log, &host, &why).await;
                return;
            }
        };

        let head_text = String::from_utf8_lossy(headers);
        let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {authority}\r\n");
        for l in head_text.lines() {
            let l = l.trim_end_matches('\r');
            let low = l.to_lowercase();
            // 逐跳头不透传上游。
            let name = low.split(':').next().unwrap_or("").trim();
            if name.is_empty()
                || name == "host"
                || name == "proxy-authorization"
                || upstream::is_hop_by_hop(name)
            {
                continue;
            }
            req.push_str(l);
            req.push_str("\r\n");
        }
        // 一次交换一条连接。
        req.push_str("Connection: close\r\n");
        req.push_str("\r\n");
        let mut head_sent = upstream.write_all(req.as_bytes()).await.is_ok();
        if head_sent && !body_prefix.is_empty() {
            head_sent = upstream.write_all(body_prefix).await.is_ok();
        }
        let recv = if head_sent {
            bidir_copy(&mut client, &mut upstream, None, cancel)
                .await
                .1
        } else {
            0
        };
        // system-dns 腿不记游标。
        if ip != "system-dns" {
            if recv > 0 {
                pool::cursor_note(&host, &ip);
            } else {
                pool::note_failure(&host, &ip, None).await;
            }
        }
    }
}

/// 回写裸状态行。
const DENY_502: &[u8] = b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n";
const DENY_400: &[u8] = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
const DENY_501: &[u8] = b"HTTP/1.1 501 Not Implemented\r\nContent-Length: 0\r\n\r\n";

async fn deny<S: AsyncWrite + Unpin>(client: &mut S, status_line: &[u8]) {
    let _ = client.write_all(status_line).await;
}

/// 无可用上游时返回 502 并记录原因。
async fn reject<S: AsyncWrite + Unpin>(client: &mut S, log: &LogFn, host: &str, why: &str) {
    deny(client, DENY_502).await;
    log(&format!("[拒绝] {host} 无可用上游({why})"));
}

async fn read_head(client: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 8192];
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(HEAD_TIMEOUT_SECS);
    loop {
        if buf.len() >= 65536 || find_head_end(&buf).is_some() {
            break;
        }
        // 读错误时续传已有内容，空内容才报 EOF。
        let n = match tokio::time::timeout_at(deadline, client.read(&mut chunk)).await {
            Err(_) | Ok(Err(_)) | Ok(Ok(0)) => {
                if buf.is_empty() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "读请求头失败",
                    ));
                }
                break;
            }
            Ok(Ok(n)) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok(buf)
}

/// 查找头块结束位置。
fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// 判断明文请求是否声明分块体。
fn headers_have_chunked(headers: &[u8]) -> bool {
    String::from_utf8_lossy(headers).lines().any(|l| {
        let low = l.to_ascii_lowercase();
        low.starts_with("transfer-encoding:") && low.contains("chunked")
    })
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

/// 去掉 Host 的端口，兼容 IPv6 字面量。
pub fn host_only(h: &str) -> &str {
    if let Some(idx) = h.rfind(':') {
        if !h[idx..].contains(']') {
            return &h[..idx];
        }
    }
    h
}

/// 解析 host:port，缺端口用默认值。
pub fn split_target(target: &str, def: u16) -> (String, u16) {
    if let Some((h, p)) = target.rsplit_once(':') {
        if !p.contains(']') {
            if let Ok(v) = p.parse::<u16>() {
                if v > 0 {
                    return (h.to_lowercase(), v);
                }
            }
        }
    }
    (target.to_lowercase(), def)
}

/// 上游唯一入口：受管域走池，其余走系统 DNS。
pub async fn connect_upstream(host: &str, port: u16) -> Result<(Dialed, String), String> {
    // 非 443 不走 IP 路由表。
    if port == 443 && crate::robot::route::is_managed(host) {
        // 按分类选择竞速或串发。
        return if crate::robot::route::is_content(host) {
            crate::robot::tcp_race_connect(host).await
        } else {
            crate::robot::serial_dial_skip(
                crate::robot::DialSkip {
                    host,
                    tls_handshake: false,
                },
                None,
            )
            .await
        };
    }
    // 表外或非 443 走系统 DNS。
    let addrs = crate::robot::resolve::system(host, port)
        .await
        .map_err(|e| e.to_string())?;
    let tcp = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        TcpStream::connect(&addrs[..]),
    )
    .await
    .map_err(|_| format!("系统 DNS 拨号超时: {host}"))?
    .map_err(|e| format!("系统 DNS 拨号失败: {host}: {e}"))?;
    let _ = tcp.set_nodelay(true);
    Ok((Either::Left(tcp), "system-dns".to_string()))
}

/// 双向透传，任一方向结束即关闭两侧。
async fn bidir_copy<A, B>(
    a: &mut A,
    b: &mut B,
    first_byte: Option<std::time::Duration>,
    cancel: CancellationToken,
) -> (u64, u64)
where
    A: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
    B: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    let (mut ar, mut aw) = tokio::io::split(a);
    let (mut br, mut bw) = tokio::io::split(b);
    // 超时或停止一起收尾，正常 EOF 保留半关闭。
    let gate = CancellationToken::new();
    let pair = async {
        tokio::join!(
            copy_with_first_byte_timeout(&mut ar, &mut bw, None, gate.clone()),
            copy_with_first_byte_timeout(&mut br, &mut aw, first_byte, gate.clone()),
        )
    };
    let flow = async {
        tokio::select! {
            _ = cancel.cancelled() => {
                gate.cancel();
                (0, 0)
            }
            v = pair => v,
        }
    };
    if first_byte.is_some() {
        // 透明隧道有总时长上限。
        match tokio::time::timeout(
            std::time::Duration::from_secs(config::TUNNEL_MAX_LIFETIME_SECS),
            flow,
        )
        .await
        {
            Ok(v) => v,
            Err(_) => {
                gate.cancel();
                (0, 0)
            }
        }
    } else {
        flow.await
    }
}

/// 转发单向数据，可选首字节看门狗。
async fn copy_with_first_byte_timeout<R, W>(
    r: &mut R,
    w: &mut W,
    first_byte: Option<std::time::Duration>,
    gate: CancellationToken,
) -> u64
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; 32 * 1024];
    let mut total = 0u64;
    if let Some(dur) = first_byte {
        let read = tokio::select! {
            v = tokio::time::timeout(dur, r.read(&mut buf)) => v,
            _ = gate.cancelled() => {
                let _ = w.shutdown().await;
                return total;
            }
        };
        match read {
            Ok(Ok(n)) if n > 0 => {
                if w.write_all(&buf[..n]).await.is_err() {
                    return total;
                }
                total += n as u64;
            }
            _ => {
                // 首字节超时则两路一起收尾。
                gate.cancel();
                let _ = w.shutdown().await;
                return total;
            }
        }
    }
    loop {
        let n = tokio::select! {
            v = r.read(&mut buf) => v,
            _ = gate.cancelled() => break,
        };
        let n = match n {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        if w.write_all(&buf[..n]).await.is_err() {
            break;
        }
        total += n as u64;
    }
    let _ = w.shutdown().await;
    total
}

#[cfg(test)]
#[path = "../tests/server/mod.rs"]
mod tests;
