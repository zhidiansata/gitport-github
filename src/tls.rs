//! TLS 握手底座：Chrome 指纹上下文、限时握手与连接 IO 装箱。
//! 拨号腿（robot::hands）与 DoH（resolver::doh）共用；不引用机器人模块。

use boring::ssl::{
    NameType, Ssl, SslContextBuilder, SslMethod, SslSession, SslSessionCacheMode, SslVerifyMode,
};

use std::collections::HashMap;
use std::time::Duration;
use tokio::net::TcpStream;

pub type BoringTls = tokio_boring::SslStream<TcpStream>;

/// 已握手连接 IO 的能力合集（异步读写 + 可取消 + 线程安全）。
pub trait IoStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> IoStream for T {}

/// 已握手的连接 IO（统一装箱，便于跨模块交付看护任务）。
pub type BoxIo = Box<dyn IoStream>;

/// 内存 TLS 会话恢复缓存，仅 1-RTT；测试直查缓存键。
pub(crate) fn session_cache() -> &'static std::sync::Mutex<HashMap<String, SslSession>> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, SslSession>>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

pub(crate) fn apply_cached_session(ssl: &mut Ssl, mode: &str) {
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
    ctx_b.set_session_cache_mode(SslSessionCacheMode::CLIENT);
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
        Duration::from_millis(crate::base::TLS_HANDSHAKE_TIMEOUT_MS),
        tokio_boring::SslStreamBuilder::new(ssl, tcp).connect(),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, format!("{label}TLS 握手超时")))?
    .map_err(|e| std::io::Error::other(format!("{label}TLS 握手失败: {e}")))
}

/// 核对协商出的 ALPN，不符即失败。
pub(crate) fn require_alpn(tls: &BoringTls, expected: &[u8], who: &str) -> std::io::Result<()> {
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
