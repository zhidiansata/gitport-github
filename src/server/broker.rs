//! TLS Broker：给 godl CLI 的 Named Pipe 通道（不监听任何 TCP 端口）。
//! 控制管道 `\\.\pipe\GitPort.Broker` 收一行 `{"op":"acquire","host":"..."}`，
//! 主程序按路由表分流完成 BoringSSL 握手（表内无 SNI+h2、表外带 SNI+h2），
//! 为每个租约创建 `\\.\pipe\GitPort.Lease.<id>`，把解密后的明文 h2 字节流交给 CLI。
//! CLI 关闭控制管道即释放该连接名下全部租约；数据管道 EOF 自动关上游 TLS。

use crate::config;
use crate::robot::hands::{self, BoringTls, Dialed};
use crate::server::{bidir_copy, connect_upstream};
use crate::util::LogFn;
use serde::Deserialize;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use tokio_util::sync::CancellationToken;

const CONTROL_PIPE: &str = r"\\.\pipe\GitPort.Broker";
const LEASE_PREFIX: &str = r"\\.\pipe\GitPort.Lease.";
static LEASE_SEQ: AtomicU64 = AtomicU64::new(1);

pub struct TlsBrokerServer {
    pub log: LogFn,
}

static BROKER_CTX: std::sync::Mutex<Option<CancellationToken>> = std::sync::Mutex::new(None);
static BROKER_JOIN: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>> =
    std::sync::Mutex::new(None);

/// 与代理同生命周期：启动存句柄，退出统一收口。
pub fn start_broker_with(
    rt: &tokio::runtime::Runtime,
    srv: Arc<TlsBrokerServer>,
) -> Result<(), String> {
    rt.handle().block_on(async {
        let mut opts = ServerOptions::new();
        opts.first_pipe_instance(true)
            .max_instances(16)
            .reject_remote_clients(true);
        let first = opts
            .create(CONTROL_PIPE)
            .map_err(|e| format!("控制管道创建失败(已有实例?): {e}"))?;
        let ctx = CancellationToken::new();
        let join = tokio::spawn(serve(srv, first, ctx.clone()));
        *BROKER_CTX.lock().unwrap() = Some(ctx);
        *BROKER_JOIN.lock().unwrap() = Some(join);
        Ok(())
    })
}

pub fn stop_broker(rt: &tokio::runtime::Runtime) {
    rt.handle().block_on(async {
        let ctx = BROKER_CTX.lock().unwrap().take();
        if let Some(c) = ctx {
            c.cancel();
        }
        let join = BROKER_JOIN.lock().unwrap().take();
        if let Some(j) = join {
            let _ = j.await;
        }
    });
}

fn new_control_pipe(first: bool) -> std::io::Result<NamedPipeServer> {
    let mut opts = ServerOptions::new();
    opts.first_pipe_instance(first)
        .max_instances(16)
        .reject_remote_clients(true);
    opts.create(CONTROL_PIPE)
}

async fn serve(srv: Arc<TlsBrokerServer>, first: NamedPipeServer, ctx: CancellationToken) {
    let mut current = first;
    loop {
        let connected = tokio::select! {
            _ = ctx.cancelled() => return,
            r = current.connect() => match r {
                Ok(()) => current,
                Err(e) => {
                    (srv.log)(&format!("[TLS Broker] 控制管道连接失败: {e}"));
                    match new_control_pipe(false) {
                        Ok(s) => { current = s; continue; }
                        Err(e) => {
                            (srv.log)(&format!("[TLS Broker] 控制管道重建失败: {e}"));
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            match new_control_pipe(false) {
                                Ok(s) => { current = s; continue; }
                                Err(_) => return,
                            }
                        }
                    }
                }
            },
        };
        // 当前实例已连上，立刻为下一个 CLI 建好实例，避免连接窗口期失败。
        let next = new_control_pipe(false).ok();
        let srv_clone = srv.clone();
        let cancel = ctx.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = srv_clone.handle_client(connected, cancel.clone()) => {}
            }
        });
        current = match next {
            Some(s) => s,
            None => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                match new_control_pipe(false) {
                    Ok(s) => s,
                    Err(e) => {
                        (srv.log)(&format!("[TLS Broker] 控制管道重建失败: {e}"));
                        return;
                    }
                }
            }
        };
    }
}

#[derive(Deserialize)]
struct AcquireReq {
    op: String,
    host: String,
}

impl TlsBrokerServer {
    async fn handle_client(&self, mut ctrl: NamedPipeServer, cancel: CancellationToken) {
        let ctrl_cancel = CancellationToken::new();
        loop {
            let line = tokio::select! {
                _ = cancel.cancelled() => break,
                r = tokio::time::timeout(Duration::from_secs(5), read_line_limited(&mut ctrl, 4096)) => {
                    match r {
                        Ok(Ok(l)) => l,
                        Ok(Err(_)) => break, // EOF / 行异常：CLI 退出，释放全部租约
                        Err(_) => break,
                    }
                }
            };
            let reply = match serde_json::from_str::<AcquireReq>(&line) {
                Ok(req) if req.op == "acquire" => match acquire_tls(&req.host).await {
                    Ok((mut tls, peer_ip)) => {
                        let id = LEASE_SEQ.fetch_add(1, Ordering::Relaxed);
                        let pipe = format!("{LEASE_PREFIX}{id}");
                        let mut opts = ServerOptions::new();
                        opts.max_instances(1).reject_remote_clients(true);
                        match opts.create(&pipe) {
                            Ok(mut lease_server) => {
                                let lc = ctrl_cancel.clone();
                                let log = self.log.clone();
                                let host = req.host.clone();
                                let ip = peer_ip.clone();
                                tokio::spawn(async move {
                                    tokio::select! {
                                        _ = lc.cancelled() => {}
                                        r = lease_server.connect() => match r {
                                            Ok(()) => {
                                                let (sent, recv) = bidir_copy(
                                                    &mut lease_server,
                                                    &mut tls,
                                                    Some(Duration::from_secs(
                                                        config::TUNNEL_FIRST_BYTE_TIMEOUT_SECS,
                                                    )),
                                                    false,
                                                    lc,
                                                )
                                                .await;
                                                if crate::server::mitm::quiet::first_time(
                                                    "broker-bytes", &host,
                                                ) {
                                                    (log)(&format!(
                                                        "[TLS Broker] {host} via {ip}: ↑{sent} ↓{recv}B"
                                                    ));
                                                }
                                            }
                                            Err(e) => {
                                                (log)(&format!(
                                                    "[TLS Broker] {host} 数据管道连接失败: {e}"
                                                ));
                                            }
                                        }
                                    }
                                });
                                json!({"ok": true, "pipe": pipe, "alpn": "h2", "peer_ip": peer_ip})
                            }
                            Err(e) => json!({"ok": false, "error": format!("数据管道创建失败: {e}")}),
                        }
                    }
                    Err(why) => json!({"ok": false, "error": why}),
                },
                Ok(_) => json!({"ok": false, "error": "不支持的操作"}),
                Err(e) => json!({"ok": false, "error": format!("请求解析失败: {e}")}),
            };
            if ctrl
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
        ctrl_cancel.cancel();
    }
}

/// 按路由表分流握手：表内无 SNI+h2（复用生产直连池握手），表外带 SNI+h2（镜像 CDN）。
async fn acquire_tls(host: &str) -> Result<(BoringTls, String), String> {
    if host.is_empty()
        || host.contains(':')
        || host.contains('/')
        || host.contains('\\')
        || host.contains(' ')
    {
        return Err("非法 host".to_string());
    }
    if crate::robot::route::is_managed(host) {
        let (dialed, ip) = connect_upstream(host, 443).await?;
        let tcp = match dialed {
            Dialed::Plain(t) => t,
            Dialed::Tls(_) => return Err("表内拨号不应返回已握手 TLS".to_string()),
        };
        let tls = hands::tls_connect(tcp)
            .await
            .map_err(|e| e.to_string())?;
        Ok((tls, ip))
    } else {
        let tls = hands::dial_host_h2(host)
            .await
            .map_err(|e| e.to_string())?;
        Ok((tls, "system-dns".to_string()))
    }
}

/// 逐字节读一行（\n 终止，上限 cap 字节），不越过行尾。
async fn read_line_limited(
    sock: &mut NamedPipeServer,
    cap: usize,
) -> std::io::Result<String> {
    let mut buf: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = sock.read(&mut byte).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "连接关闭",
            ));
        }
        if byte[0] == b'\n' {
            break;
        }
        buf.push(byte[0]);
        if buf.len() > cap {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "请求行超长",
            ));
        }
    }
    Ok(String::from_utf8_lossy(&buf)
        .trim_end_matches('\r')
        .to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acquire_rejects_bad_host() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for host in ["", "example.com:443", "a/b", "a b"] {
            assert!(rt.block_on(acquire_tls(host)).is_err(), "应拒绝: {host:?}");
        }
    }
}
