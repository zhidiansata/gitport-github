//! 下载通道服务：给 godl CLI 的专用本地口子（仅绑 127.0.0.1，端口 DL_TUNNEL_PORT）。
//! 行协议 DLT1：客户端发 `DLT1 <host>:443\n`，服务端回 `OK <ip>\n` 后双向透传，或 `ERR <原因>\n` 断开。
//! 上游拨号复用 connect_upstream（表内 TCP 竞速/会话串发、表外系统 DNS——全是裸 TCP），
//! TLS 由隧道两端的 CLI 自己做（透传看不见 ClientHello，无 SNI 配方留在 CLI）。
//! 不写浏览器记账（游标回写/失败沉底），只留日志——下载拨号不污染浏览器 IP 游标。

use crate::config;
use crate::server::{bidir_copy, connect_upstream};
use crate::util::LogFn;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub struct DlTunnelServer {
    pub log: LogFn,
}

static DL_CTX: std::sync::Mutex<Option<CancellationToken>> = std::sync::Mutex::new(None);
static DL_JOIN: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>> = std::sync::Mutex::new(None);

/// 与代理同款生命周期：启动存句柄，退出统一收口。
pub fn start_dl_tunnel_with(
    rt: &tokio::runtime::Runtime,
    srv: Arc<DlTunnelServer>,
    port: u16,
) -> Result<(), String> {
    rt.handle().block_on(async {
        let ln = TcpListener::bind(("127.0.0.1", port))
            .await
            .map_err(|e| format!("端口 {port} 绑定失败(被占用?): {e}"))?;
        let ctx = CancellationToken::new();
        let join = tokio::spawn(serve(srv, ln, ctx.clone()));
        *DL_CTX.lock().unwrap() = Some(ctx);
        *DL_JOIN.lock().unwrap() = Some(join);
        Ok(())
    })
}

pub fn stop_dl_tunnel(rt: &tokio::runtime::Runtime) {
    rt.handle().block_on(async {
        let ctx = DL_CTX.lock().unwrap().take();
        if let Some(c) = ctx {
            c.cancel();
        }
        let join = DL_JOIN.lock().unwrap().take();
        if let Some(j) = join {
            let _ = j.await;
        }
    });
}

async fn serve(srv: Arc<DlTunnelServer>, ln: TcpListener, ctx: CancellationToken) {
    loop {
        let (conn, _) = tokio::select! {
            _ = ctx.cancelled() => return,
            r = ln.accept() => match r {
                Ok(c) => c,
                Err(_) => {
                    if ctx.is_cancelled() {
                        return;
                    }
                    // 持续性错误小睡 100ms 再试，防全速空转烧核。
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        let srv = srv.clone();
        let cancel = ctx.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = srv.handle_conn(conn, cancel.clone()) => {}
            }
        });
    }
}

impl DlTunnelServer {
    async fn handle_conn(&self, mut client: tokio::net::TcpStream, cancel: CancellationToken) {
        let _ = client.set_nodelay(true);
        // 限时读请求行（字节递进，不越过 \n——行后的字节属于隧道本体，一个都不能吞）。
        let line = match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            read_line_limited(&mut client, 512),
        )
        .await
        {
            Ok(Ok(l)) => l,
            Ok(Err(e)) => {
                (self.log)(&format!("[DL隧道] 请求行读取失败: {e}"));
                return;
            }
            Err(_) => {
                (self.log)("[DL隧道] 请求行超时(5s), 断开");
                return;
            }
        };
        let Some(target) = line.strip_prefix("DLT1 ") else {
            err_line(&mut client, "protocol: 需要 DLT1 <host>:443").await;
            return;
        };
        let (host, port) = crate::server::split_target(target, 443);
        if host.is_empty() {
            err_line(&mut client, "目标为空").await;
            return;
        }
        if port != 443 {
            err_line(&mut client, &format!("仅支持 443, 得到 {port}")).await;
            return;
        }
        // 上游拨号：表内竞速/串发、表外系统 DNS——与浏览器隧道同一入口。
        let (mut upstream, ip) = match connect_upstream(&host, 443).await {
            Ok(v) => v,
            Err(why) => {
                err_line(&mut client, &why).await;
                if crate::server::mitm::quiet::first_time("dl-connect", &host) {
                    (self.log)(&format!("[DL隧道] {host} ❌ {why}"));
                }
                return;
            }
        };
        if client
            .write_all(format!("OK {ip}\n").as_bytes())
            .await
            .is_err()
        {
            return;
        }
        if crate::server::mitm::quiet::first_time("dl-connect", &host) {
            (self.log)(&format!("[DL隧道] {host} via {ip} -> OK已发, 开始透传"));
        }
        let (rd, wr) = client.into_split();
        let mut client_rw = tokio::io::join(rd, wr);
        let (sent, recv) = bidir_copy(
            &mut client_rw,
            &mut upstream,
            Some(std::time::Duration::from_secs(
                config::TUNNEL_FIRST_BYTE_TIMEOUT_SECS,
            )),
            true,
            cancel,
        )
        .await;
        if crate::server::mitm::quiet::first_time("dl-bytes", &host) {
            (self.log)(&format!("[DL隧道] {host} via {ip}: ↑{sent} ↓{recv}B"));
        }
    }
}

async fn err_line<S>(sock: &mut S, why: &str)
where
    S: AsyncWrite + Unpin,
{
    let _ = sock.write_all(format!("ERR {why}\n").as_bytes()).await;
}

/// 逐字节读一行（\n 终止，上限 cap 字节），不越过行尾——隧道首字节从 \n 之后开始。
async fn read_line_limited(
    sock: &mut tokio::net::TcpStream,
    cap: usize,
) -> std::io::Result<String> {
    let mut buf: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = sock.read(&mut byte).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "连接在读到行尾前关闭",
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

    async fn test_srv() -> (std::net::SocketAddr, CancellationToken) {
        let ln = TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = ln.local_addr().unwrap();
        let ctx = CancellationToken::new();
        let log: LogFn = Arc::new(|_| {});
        tokio::spawn(serve(
            Arc::new(DlTunnelServer { log }),
            ln,
            ctx.clone(),
        ));
        (addr, ctx)
    }

    async fn read_reply(c: &mut tokio::net::TcpStream) -> String {
        let mut buf = vec![0u8; 128];
        let n = tokio::time::timeout(std::time::Duration::from_secs(2), c.read(&mut buf))
            .await
            .expect("回执超时")
            .expect("连接被断开");
        String::from_utf8_lossy(&buf[..n]).to_string()
    }

    // 坏请求行：立刻回 ERR（不触上游拨号，纯本地）。
    #[tokio::test]
    async fn bad_request_line_gets_err() {
        let (addr, _ctx) = test_srv().await;
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"GET / HTTP/1.1\n").await.unwrap();
        let got = read_reply(&mut c).await;
        assert!(got.starts_with("ERR "), "应回 ERR: {got:?}");
        assert!(got.contains("DLT1"), "应提示协议形态: {got:?}");
    }

    // 非 443 端口：ERR（协议 v1 只放 443）。
    #[tokio::test]
    async fn non_443_target_gets_err() {
        let (addr, _ctx) = test_srv().await;
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"DLT1 example.invalid:8080\n").await.unwrap();
        let got = read_reply(&mut c).await;
        assert!(got.starts_with("ERR "), "应回 ERR: {got:?}");
        assert!(got.contains("443"), "应点名端口限制: {got:?}");
    }
}
