//! h2 客户端发送原语与通道连接体：出站头策略、开流、收体与请求体泵。
//! 仅对外提供纯函数式原语，不反向调用业务模块；池账本字段（id、在途计数、last_used）由 pool 自理。

use crate::base::LogFn;
use bytes::Bytes;
use http_body_util::BodyExt;
use std::sync::atomic::AtomicU32;
use std::sync::Arc;

/* ---------- 通道连接体 ---------- */

/// 一条已握手的 h2 通道连接体：只装连接本身，不含池的通道 id 与在途计数。
#[derive(Clone)]
pub struct H2ConnHandle {
    pub ip: String,
    /// 可服务的 host 名单，取通道时按它匹配。
    pub hosts: Vec<String>,
    /// 关闭信号，供竞速落败腿立即断开。
    pub close: Arc<tokio::sync::Notify>,
    pub(crate) send: h2::client::SendRequest<Bytes>,
}

impl H2ConnHandle {
    /// 新建连接体：装发送端与关闭信号；id、在途计数归 pool。
    pub(crate) fn new(ip: String, hosts: Vec<String>, send: h2::client::SendRequest<Bytes>) -> Self {
        Self {
            ip,
            hosts,
            close: Arc::new(tokio::sync::Notify::new()),
            send,
        }
    }
}

/* ---------- 响应体类型与构造器 ---------- */

pub type BoxBody = http_body_util::combinators::BoxBody<Bytes, std::io::Error>;
pub type Incoming = hyper::body::Incoming;

/// 构造 BoxBody 并映射 IO 错误。
pub fn empty_body() -> BoxBody {
    BoxBody::new(http_body_util::Empty::<Bytes>::new().map_err(std::io::Error::other))
}

pub fn full_body(b: Bytes) -> BoxBody {
    BoxBody::new(http_body_util::Full::new(b).map_err(std::io::Error::other))
}

/* ---------- 连接握手与看护工具 ---------- */

/// 已握手连接 IO 的能力合集（异步读写 + 可取消 + 线程安全）。
pub trait IoStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> IoStream for T {}

/// 已握手的连接 IO（统一装箱，便于跨模块交付看护任务）。
pub type BoxIo = Box<dyn IoStream>;

/// h2 客户端连接任务对象。
pub type H2Conn = h2::client::Connection<BoxIo, Bytes>;

/// h2 握手：最大流窗口并限时；IO 装箱后产出固定类型的连接对象。
pub async fn h2_handshake<T>(
    io: T,
    tag: &str,
) -> Result<(h2::client::SendRequest<Bytes>, H2Conn), String>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let io: BoxIo = Box::new(io);
    let h2_window = i32::MAX as u32; // h2 MAX_WINDOW_SIZE，builder assert 通过
    let mut cb = h2::client::Builder::new();
    cb.initial_window_size(h2_window)
        .initial_connection_window_size(h2_window);
    let (send, conn) = tokio::time::timeout(
        std::time::Duration::from_secs(crate::base::H2_HANDSHAKE_TIMEOUT_SECS),
        cb.handshake(io),
    )
    .await
    .map_err(|_| {
        format!(
            "h2 握手超时({}s): {tag}",
            crate::base::H2_HANDSHAKE_TIMEOUT_SECS
        )
    })?
    .map_err(|e| format!("h2 握手失败({tag}): {e}"))?;
    Ok((send, conn))
}

/// 纯看护：驱动连接直到对端关闭或收到关闭信号，退出时回调 on_exit(原因)。
pub fn spawn_h2_driver<T>(
    conn: h2::client::Connection<T, Bytes>,
    close: Arc<tokio::sync::Notify>,
    on_exit: impl FnOnce(&'static str) + Send + 'static,
) where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut conn = Box::pin(conn);
        let why: &'static str = tokio::select! {
            _ = &mut conn => "对端关闭",
            _ = close.notified() => "主动关闭",
        };
        on_exit(why);
    });
}

/* ---------- h2 发送原语 ---------- */

/// hop-by-hop 头列表。
pub fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" | "te"
    )
}

/// 纯 CDN 域剥除 Cookie 与 Authorization。
pub fn strip_credentials(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    h == "githubassets.com"
        || h.ends_with(".githubassets.com")
        || h == "github.io"
        || h.ends_with(".github.io")
}

/// 剥逐跳头与纯 CDN 域凭据，生成 h2 头帧请求。
pub(crate) fn h2_request_head(out: &hyper::Request<BoxBody>) -> Result<hyper::Request<()>, String> {
    // 按 :authority 判断是否剥凭据。
    let strip = out
        .uri()
        .authority()
        .map(|a| strip_credentials(a.host()))
        .unwrap_or(false);
    let mut builder = hyper::Request::builder()
        .method(out.method())
        .uri(out.uri());
    for (k, v) in out.headers() {
        let low = k.as_str().to_lowercase();
        if is_hop_by_hop(&low) {
            continue;
        }
        if strip && matches!(low.as_str(), "cookie" | "authorization") {
            continue;
        }
        builder = builder.header(k, v);
    }
    builder.body(()).map_err(|e| e.to_string())
}

/// 在途流计数凭据，随 body 生命周期增减（计数归池；未入池通道不计数）。
pub struct StreamGuard {
    inflight: Option<Arc<AtomicU32>>,
}

impl StreamGuard {
    fn new(inflight: Option<Arc<AtomicU32>>) -> Self {
        if let Some(c) = &inflight {
            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Self { inflight }
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        if let Some(c) = &self.inflight {
            c.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// 等待 h2 响应并构造流式响应。
pub async fn h2_recv_response(
    resp_fut: h2::client::ResponseFuture,
    guard: StreamGuard,
) -> Result<hyper::Response<BoxBody>, String> {
    let resp = resp_fut.await.map_err(|e| format!("h2 响应: {e}"))?;
    let (parts, mut recv) = resp.into_parts();
    let body_stream = futures_util::stream::poll_fn(move |cx| {
        // guard 随 body 存活并归还槽位。
        let _keep = &guard;
        match recv.poll_data(cx) {
            std::task::Poll::Ready(Some(Ok(chunk))) => {
                let _ = recv.flow_control().release_capacity(chunk.len());
                std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))))
            }
            std::task::Poll::Ready(Some(Err(e))) => {
                std::task::Poll::Ready(Some(Err(std::io::Error::other(e))))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    });
    Ok(hyper::Response::from_parts(
        parts,
        BoxBody::new(http_body_util::StreamBody::new(body_stream)),
    ))
}

/// 开流三步：等配额、剥逐跳头、发头帧。
pub async fn h2_open_stream(
    conn: &H2ConnHandle,
    inflight: Option<&Arc<AtomicU32>>,
    out: &hyper::Request<BoxBody>,
    eos: bool,
) -> Result<
    (
        h2::client::ResponseFuture,
        h2::SendStream<Bytes>,
        StreamGuard,
    ),
    String,
> {
    let mut send = conn.send.clone();
    send = send.ready().await.map_err(|e| format!("h2 流配额: {e}"))?;
    let (fut, stream) = send
        .send_request(h2_request_head(out)?, eos)
        .map_err(|e| format!("h2 发送: {e}"))?;
    // 流建出后才计入在途（池通道传计数，未入池传 None）。
    Ok((fut, stream, StreamGuard::new(inflight.cloned())))
}

pub async fn h2_send(
    conn: &H2ConnHandle,
    inflight: Option<&Arc<AtomicU32>>,
    out: &hyper::Request<BoxBody>,
    body: &Option<Bytes>,
) -> Result<hyper::Response<BoxBody>, String> {
    let has_body = body.as_ref().is_some_and(|b| !b.is_empty());
    let (resp_fut, mut send_stream, guard) =
        h2_open_stream(conn, inflight, out, !has_body).await?;
    if has_body {
        send_stream
            .send_data(body.as_ref().unwrap().clone(), true)
            .map_err(|e| format!("h2 请求体: {e}"))?;
    }
    h2_recv_response(resp_fut, guard).await
}

/// 按对端窗口发送请求体，断开不补 EOS。
pub fn h2_spawn_pump(
    mut send: h2::SendStream<Bytes>,
    mut body: BoxBody,
    log: LogFn,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut sent: u64 = 0;
        loop {
            let frame = match body.frame().await {
                Some(Ok(f)) => f,
                Some(Err(e)) => {
                    (log)(&format!(
                        "[上游] 请求体转发中止(已发 {sent}B): 客户端读取失败 {e}"
                    ));
                    return;
                }
                None => break,
            };
            let mut chunk = match frame.into_data() {
                Ok(d) => d,
                Err(_) => break, // 尾帧（trailer 类）：按体结束处理
            };
            while !chunk.is_empty() {
                send.reserve_capacity(chunk.len());
                match std::future::poll_fn(|cx| send.poll_capacity(cx)).await {
                    Some(Ok(n)) if n > 0 => {
                        let piece = chunk.split_to(n.min(chunk.len()));
                        sent += piece.len() as u64;
                        if let Err(e) = send.send_data(piece, false) {
                            (log)(&format!("[上游] 请求体转发中止(已发 {sent}B): {e}"));
                            return;
                        }
                    }
                    Some(Ok(_)) => {} // 授予 0：继续等下次窗口唤醒
                    Some(Err(e)) => {
                        (log)(&format!(
                            "[上游] 请求体转发流控窗口错误(已发 {sent}B): {e}"
                        ));
                        return;
                    }
                    None => {
                        (log)(&format!("[上游] 请求体转发: 上游重置流(已发 {sent}B)"));
                        return;
                    }
                }
            }
        }
        let _ = send.send_data(Bytes::new(), true);
    })
}
