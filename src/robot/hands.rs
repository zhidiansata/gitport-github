//! 握手执行器：造 Chrome 指纹 TLS 连接，按需带 SNI 或 ECH。

use crate::base::TCP_CONNECT_TIMEOUT_MS;
use crate::tls::{apply_cached_session, client_ssl, require_alpn, tls_handshake, BoringTls};
use foreign_types::{ForeignType, ForeignTypeRef};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_util::either::Either;

pub type Dialed = Either<TcpStream, BoringTls>;

/// 无 SNI 的 h2 握手。
async fn tls_connect(tcp: TcpStream) -> std::io::Result<BoringTls> {
    let ssl = client_ssl()?;
    let tls = tls_handshake(ssl, tcp, "").await?;
    require_alpn(&tls, b"h2", "上游")?;
    Ok(tls)
}

static DIAL_GATE: tokio::sync::OnceCell<Arc<tokio::sync::Semaphore>> =
    tokio::sync::OnceCell::const_new();

async fn gate_acquire() -> tokio::sync::SemaphorePermit<'static> {
    let gate = DIAL_GATE
        .get_or_init(|| async {
            Arc::new(tokio::sync::Semaphore::new(crate::base::DIAL_GATE_SIZE))
        })
        .await;
    gate.acquire().await.expect("信号量未关闭")
}

/// 拨号端口，生产为 443。
#[cfg(not(test))]
fn dial_port() -> u16 {
    443
}

#[cfg(test)]
static TEST_DIAL_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(0);

#[cfg(test)]
fn dial_port() -> u16 {
    match TEST_DIAL_PORT.load(std::sync::atomic::Ordering::SeqCst) {
        0 => 443,
        p => p,
    }
}

/// 测试专用，0 复位为 443。
#[cfg(test)]
pub fn set_dial_port(p: u16) {
    TEST_DIAL_PORT.store(p, std::sync::atomic::Ordering::SeqCst);
}

/// 限时 TCP 连接，启用 nodelay。
async fn tcp_connect_timeout<A: tokio::net::ToSocketAddrs>(
    addrs: A,
    ms: u64,
    label: &str,
) -> std::io::Result<TcpStream> {
    let tcp = tokio::time::timeout(Duration::from_millis(ms), TcpStream::connect(addrs))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, format!("{label}拨号超时"))
        })??;
    let _ = tcp.set_nodelay(true);
    Ok(tcp)
}

/// 按拨号端口建立限时 TCP 连接。
async fn tcp_connect(ip: &str) -> std::io::Result<TcpStream> {
    let addr = format!("{ip}:{}", dial_port());
    tcp_connect_timeout(&addr, TCP_CONNECT_TIMEOUT_MS, "TCP ").await
}

/// 拨号内核：TCP 后按需建立无 SNI TLS。
async fn dial_one_inner(ip: &str, tls_handshake: bool) -> std::io::Result<Dialed> {
    let tcp = tcp_connect(ip).await?;

    if !tls_handshake {
        return Ok(Either::Left(tcp));
    }

    let tls = tls_connect(tcp).await?;
    Ok(Either::Right(tls))
}

/// 带全局并发闸门的拨号入口。
pub async fn dial_one(ip: &str, tls_handshake: bool) -> std::io::Result<Dialed> {
    let _permit = gate_acquire().await;
    dial_one_inner(ip, tls_handshake).await
}

/// ECH 拨号：内层锁真名，内层被拒即作废钥匙。
pub async fn dial_one_ech(ip: &str, host: &str, ech_name: &str) -> std::io::Result<Dialed> {
    let _permit = gate_acquire().await;
    let tcp = tcp_connect(ip).await?;
    let mut ssl = client_ssl()?;
    ssl.set_hostname(host)
        .map_err(|e| std::io::Error::other(format!("ECH 真名设置失败: {e}")))?;
    // 获取 ECH 钥匙，命中缓存直接返回。
    let cfg = crate::resolver::ech(ech_name).await?;
    // SAFETY: 握手前装信封；SSL_set1_ech_config_list 只读这串字节。
    unsafe {
        if boring_sys::SSL_set1_ech_config_list(ssl.as_ptr(), cfg.as_ptr(), cfg.len()) != 1 {
            return Err(std::io::Error::other("ECH 公钥字节不被接受(格式非法)".to_string()));
        }
    }
    let tls = tls_handshake(ssl, tcp, "ECH ").await?;
    // 内层被拒说明连接用了外层身份，必须失败。
    if unsafe { boring_sys::SSL_ech_accepted(tls.ssl().as_ptr()) } != 1 {
        crate::resolver::invalidate_ech(ech_name);
        return Err(std::io::Error::other("ECH 内层未被接受(公钥可能过期)".to_string()));
    }
    Ok(Either::Right(tls))
}

/// 测速拨号：返回 (连接, 拨号毫秒, 排队毫秒)。
pub async fn dial_one_timed(ip: &str) -> std::io::Result<(Dialed, u64, u64)> {
    let t_wait = std::time::Instant::now();
    let _permit = gate_acquire().await;
    let queued_ms = t_wait.elapsed().as_millis() as u64;
    let t0 = std::time::Instant::now();
    let d = dial_one_inner(ip, true).await?;
    Ok((d, t0.elapsed().as_millis() as u64, queued_ms))
}

/// 按域名拨纯 TLS，SNI=host，仅接受协商出 h2。
pub(super) async fn dial_host(host: &str) -> std::io::Result<BoringTls> {
    let mut ssl = client_ssl()?;
    // 镜像拨号带 host 作 SNI。
    ssl.set_hostname(host)
        .map_err(|e| std::io::Error::other(format!("SNI 设置失败: {e}")))?;
    apply_cached_session(&mut ssl, host);
    let addrs = crate::resolver::system(host, 443).await?;
    let tcp = tcp_connect_timeout(&addrs[..], TCP_CONNECT_TIMEOUT_MS, "镜像").await?;
    let tls = tls_handshake(ssl, tcp, "镜像 ").await?;
    require_alpn(&tls, b"h2", "镜像")?;
    Ok(tls)
}


#[cfg(test)]
#[path = "../tests/robot/hands.rs"]
pub(crate) mod tests; // 测试证书材料定位给 MITM 下载门的本机假上游复用
