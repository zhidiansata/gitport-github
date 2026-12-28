//! 握手执行器：造 Chrome 指纹 TLS 连接，按需带 SNI 或 ECH。

use crate::config::{TCP_CONNECT_TIMEOUT_MS, TLS_HANDSHAKE_TIMEOUT_MS};
use boring::ssl::{NameType, Ssl, SslContextBuilder, SslMethod, SslSession, SslVerifyMode};
use foreign_types::{ForeignType, ForeignTypeRef};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_util::either::Either;

pub type BoringTls = tokio_boring::SslStream<TcpStream>;

pub type Dialed = Either<TcpStream, BoringTls>;

/// 内存 TLS 会话恢复缓存，仅 1-RTT。
fn session_cache() -> &'static std::sync::Mutex<HashMap<String, SslSession>> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, SslSession>>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn apply_cached_session(ssl: &mut Ssl, mode: &str) {
    // 无 SNI 时传空键，恒走完整握手。
    let ticket = session_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(mode)
        .cloned();
    if let Some(s) = ticket {
        // SAFETY: 握手前注入；SslSession 是 Send+Sync。
        unsafe {
            let _ = ssl.set_session(&s);
        }
    }
}

fn build_ssl_context() -> std::io::Result<boring::ssl::SslContext> {
    let mut ctx_b = SslContextBuilder::new(SslMethod::tls())
        .map_err(|e| std::io::Error::other(format!("BoringSSL 上下文初始化失败: {e}")))?;
    // 不校验证书，TLS 仅负责加密。
    ctx_b.set_verify(SslVerifyMode::NONE);
    ctx_b.set_grease_enabled(true);
    // 声明 ALPN h2 与 http/1.1。
    ctx_b
        .set_alpn_protos(b"\x02h2\x08http/1.1")
        .map_err(|e| std::io::Error::other(format!("ALPN 配置失败: {e}")))?;
    // 会话注入由 apply_cached_session 显式完成。
    ctx_b.set_session_cache_mode(boring::ssl::SslSessionCacheMode::CLIENT);
    ctx_b.set_new_session_callback(|ssl, session| {
        if let Some(sni) = ssl.servername(NameType::HOST_NAME) {
            if !sni.is_empty() {
                session_cache()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(sni.to_owned(), session);
            }
        }
    });
    Ok(ctx_b.build())
}

fn default_ssl_context() -> std::io::Result<&'static boring::ssl::SslContext> {
    static CTX: std::sync::OnceLock<boring::ssl::SslContext> = std::sync::OnceLock::new();
    if let Some(ctx) = CTX.get() {
        return Ok(ctx);
    }
    let built = build_ssl_context()?;
    let _ = CTX.set(built);
    Ok(CTX.get().expect("上下文刚已写入"))
}

/// 创建不校验证书的握手上下文。
pub(crate) fn client_ssl() -> std::io::Result<Ssl> {
    Ssl::new(default_ssl_context()?).map_err(|e| std::io::Error::other(format!("Ssl 初始化失败: {e}")))
}

/// 限时完成 TLS 握手，label 用于错误归因。
pub(crate) async fn tls_handshake(
    ssl: Ssl,
    tcp: TcpStream,
    label: &str,
) -> std::io::Result<BoringTls> {
    tokio::time::timeout(
        Duration::from_millis(TLS_HANDSHAKE_TIMEOUT_MS),
        tokio_boring::SslStreamBuilder::new(ssl, tcp).connect(),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, format!("{label}TLS 握手超时")))?
    .map_err(|e| std::io::Error::other(format!("{label}TLS 握手失败: {e}")))
}

/// 核对协商出的 ALPN，不符即失败。
fn require_alpn(tls: &BoringTls, expected: &[u8], who: &str) -> std::io::Result<()> {
    let proto = tls.ssl().selected_alpn_protocol().unwrap_or_default();
    if proto == expected {
        return Ok(());
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!(
            "{who}未协商出 {}(得到 {:?})",
            String::from_utf8_lossy(expected),
            String::from_utf8_lossy(proto)
        ),
    ))
}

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
            Arc::new(tokio::sync::Semaphore::new(crate::config::DIAL_GATE_SIZE))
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
    let cfg = super::resolve::ech(ech_name).await?;
    // SAFETY: 握手前装信封；SSL_set1_ech_config_list 只读这串字节。
    unsafe {
        if boring_sys::SSL_set1_ech_config_list(ssl.as_ptr(), cfg.as_ptr(), cfg.len()) != 1 {
            return Err(std::io::Error::other("ECH 公钥字节不被接受(格式非法)".to_string()));
        }
    }
    let tls = tls_handshake(ssl, tcp, "ECH ").await?;
    // 内层被拒说明连接用了外层身份，必须失败。
    if unsafe { boring_sys::SSL_ech_accepted(tls.ssl().as_ptr()) } != 1 {
        super::resolve::invalidate(ech_name);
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

/// 按域名拨纯 TLS，SNI=host 并指定 ALPN。
pub async fn dial_host(host: &str, alpn: &[u8]) -> std::io::Result<BoringTls> {
    let mut ssl = client_ssl()?;
    if alpn == b"http/1.1" {
        // 只声明 http/1.1。
        ssl.set_alpn_protos(alpn)
            .map_err(|e| std::io::Error::other(format!("ALPN 配置失败: {e}")))?;
    }
    // 镜像拨号带 host 作 SNI。
    ssl.set_hostname(host)
        .map_err(|e| std::io::Error::other(format!("SNI 设置失败: {e}")))?;
    apply_cached_session(&mut ssl, host);
    let addrs = super::resolve::system(host, 443).await?;
    let tcp = tcp_connect_timeout(&addrs[..], TCP_CONNECT_TIMEOUT_MS, "镜像").await?;
    let tls = tls_handshake(ssl, tcp, "镜像 ").await?;
    require_alpn(&tls, alpn, "镜像")?;
    Ok(tls)
}

// 公共拨号簿记：游标、认领与串发表。

use crate::robot::route;
use crate::util::lock;
use std::collections::HashSet;
use std::sync::{LazyLock, Mutex};

/// 串发路由游标表，内容域不记游标。
static SERIAL: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// 安装串发表。
pub(crate) fn serial_install(last_ip: &[(String, String)]) {
    let keys: HashSet<String> = route::cursor_keys().into_iter().collect();
    let mut tab = HashMap::new();
    for (key, ip) in last_ip {
        if !ip.is_empty() && keys.contains(key) {
            tab.insert(key.clone(), ip.clone());
        }
    }
    *lock(&SERIAL) = Some(tab);
}

/// 回写串发游标，空值删键。
pub fn cursor_note(host: &str, ip: &str) {
    let Some(row) = route::route_for(host) else {
        return;
    };
    if row.content {
        return;
    }
    let key = row.key.clone();
    if let Some(t) = lock(&SERIAL).as_mut() {
        if ip.is_empty() {
            t.remove(&key);
        } else {
            t.insert(key, ip.to_string());
        }
    }
}

/// 清游标，内容域不处理。
pub fn cursor_clear(host: &str) {
    cursor_note(host, "");
}

/// 读取串发游标。
pub(crate) fn cursor_for(route_key: &str) -> Option<String> {
    lock(&SERIAL)
        .as_ref()?
        .get(route_key)
        .cloned()
        .filter(|s| !s.is_empty())
}

/// 提交游标并返回全量快照。
pub(crate) fn cursor_commit(route_key: &str, ip: &str) -> Vec<(String, String)> {
    let mut g = lock(&SERIAL);
    let Some(t) = g.as_mut() else { return Vec::new() };
    t.insert(route_key.to_string(), ip.to_string());
    t.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// 测试专用：内存态读取游标。
#[cfg(test)]
pub(crate) fn cursor_of(route_key: &str) -> Option<String> {
    lock(&SERIAL).as_ref()?.get(route_key).cloned()
}

/// 同一 IP 全进程至多一条拨号腿，跨 host 去重。
static DIAL_CLAIMS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// 拨号认领守卫，析构时自动释放 IP。
pub(crate) struct DialClaim {
    ip: String,
}
impl Drop for DialClaim {
    fn drop(&mut self) {
        lock(&DIAL_CLAIMS).remove(&self.ip);
    }
}

/// 认领 IP，已被占用返回 None。
pub(crate) fn claim_dial(ip: &str) -> Option<DialClaim> {
    if !lock(&DIAL_CLAIMS).insert(ip.to_string()) {
        return None;
    }
    Some(DialClaim { ip: ip.to_string() })
}

/// 清空内存游标。
pub fn clear_cursors() {
    let mut g = lock(&SERIAL);
    if let Some(t) = g.as_mut() {
        t.clear();
    }
}

#[cfg(test)]
#[path = "../tests/robot/hands.rs"]
pub(crate) mod tests; // 测试证书材料定位给 MITM 下载门的本机假上游复用
