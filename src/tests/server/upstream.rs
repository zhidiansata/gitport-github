use super::*;
use crate::base::LogFn;
use crate::server::encoding::{accepts_token, infer_encoding};
use crate::robot::h2client::{full_body, h2_spawn_pump, strip_credentials};
use bytes::Bytes;
use http_body_util::BodyExt;
use std::sync::Arc;
use hyper_util::rt::{TokioExecutor, TokioIo};

fn req(uri: &str, ae: Option<&str>) -> hyper::Request<()> {
    let mut b = hyper::Request::builder().uri(uri);
    if let Some(ae) = ae {
        b = b.header("accept-encoding", ae);
    }
    b.body(()).unwrap()
}

/// gzip;q=0 明确拒绝。
#[test]
fn accepts_gzip_respects_explicit_reject() {
    assert!(accepts_token(&req("/", Some("gzip, deflate")), "gzip"));
    assert!(accepts_token(&req("/", Some("GZIP")), "gzip"));
    assert!(accepts_token(&req("/", Some("br, gzip;q=1")), "gzip"));
    assert!(!accepts_token(&req("/", Some("gzip;q=0")), "gzip"));
    assert!(!accepts_token(&req("/", Some("br")), "gzip"));
    // 分号与等号空白合法，仍为明确拒绝。
    assert!(!accepts_token(&req("/", Some("gzip; q=0")), "gzip"));
    assert!(!accepts_token(&req("/", Some("gzip ; q=0")), "gzip"));
    assert!(!accepts_token(&req("/", Some("br, gzip;q=0")), "gzip"));
}

/// br 的 q 值解析与 gzip 一致。
#[test]
fn accepts_brotli_respects_explicit_reject() {
    assert!(accepts_token(&req("/", Some("br, gzip")), "br"));
    assert!(accepts_token(&req("/", Some("BR")), "br"));
    assert!(accepts_token(&req("/", Some("gzip;q=1, br")), "br"));
    assert!(!accepts_token(&req("/", Some("br;q=0")), "br"));
    assert!(!accepts_token(&req("/", Some("gzip")), "br"));
    // 分号与等号空白合法，仍为明确拒绝。
    assert!(!accepts_token(&req("/", Some("br; q=0")), "br"));
    assert!(!accepts_token(&req("/", Some("br ; q=0")), "br"));
    assert!(!accepts_token(&req("/", Some("gzip, br;q=0")), "br"));
}

/// zstd 与 deflate 的 q 值解析一致。
#[test]
fn accepts_zstd_and_deflate_respect_explicit_reject() {
    assert!(accepts_token(&req("/", Some("gzip, deflate, br, zstd")), "zstd"));
    assert!(accepts_token(&req("/", Some("ZSTD")), "zstd"));
    assert!(!accepts_token(&req("/", Some("gzip, deflate, br")), "zstd"));
    assert!(!accepts_token(&req("/", Some("zstd;q=0")), "zstd"));
    assert!(!accepts_token(&req("/", Some("zstd ; q=0")), "zstd"));
    assert!(accepts_token(&req("/", Some("gzip, deflate")), "deflate"));
    assert!(accepts_token(&req("/", Some("DEFLATE")), "deflate"));
    assert!(!accepts_token(&req("/", Some("gzip, br")), "deflate"));
    assert!(!accepts_token(&req("/", Some("deflate;q=0")), "deflate"));
    assert!(!accepts_token(&req("/", Some("deflate ; q=0")), "deflate"));
}

/// 上行请求体 2MB 须完整送达。
#[tokio::test]
async fn h2_body_pump_delivers_every_byte() {
    let ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap();
    // 假上游收满请求体后回写字节数。
    let srv = tokio::spawn(async move {
        let (sock, _) = ln.accept().await.unwrap();
        let svc =
            hyper::service::service_fn(|req: hyper::Request<hyper::body::Incoming>| async move {
                let n = req
                    .into_body()
                    .collect()
                    .await
                    .map(|c| c.to_bytes().len())
                    .unwrap_or(0);
                Ok::<_, std::convert::Infallible>(hyper::Response::new(full_body(Bytes::from(
                    n.to_string(),
                ))))
            });
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(sock), svc)
            .await;
    });

    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (send, conn) = h2::client::handshake(tcp).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut send = send.ready().await.unwrap();
    let head = http::Request::builder()
        .method("POST")
        .uri("https://example.test/upload")
        .body(())
        .unwrap();
    let (resp_fut, stream) = send.send_request(head, false).unwrap();

    let len = 2 * 1024 * 1024;
    let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let body = full_body(Bytes::from(payload));
    let log: LogFn = Arc::new(|_: &str| {});
    let pump = h2_spawn_pump(stream, body, log);

    let resp = tokio::time::timeout(std::time::Duration::from_secs(10), resp_fut)
        .await
        .expect("10s 内上游没收到完整请求体（泵卡住了）")
        .unwrap();
    let mut recv = resp.into_body();
    let mut echoed = Vec::new();
    while let Some(chunk) = recv.data().await {
        echoed.extend_from_slice(&chunk.unwrap());
    }
    pump.await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&echoed),
        len.to_string(),
        "上游收到的字节数应与发送量一致"
    );
    srv.abort();
}

#[test]
fn forced_encoding_prefers_full_negotiation() {
    let r = req("https://github.com/a", Some("gzip, deflate, br, zstd"));
    let out = upstream_request(&r, "github.com", crate::server::encoding::Encoding::Any).unwrap();
    assert_eq!(
        out.headers().get("accept-encoding").unwrap(),
        "br, zstd, gzip, deflate",
        "全能力客户端强制四档：服务器按自身能力选，不吃 br/zstd 时自动落 gzip"
    );

    let r_gz = req("https://github.com/a", Some("gzip, deflate"));
    let out_gz = upstream_request(&r_gz, "github.com", crate::server::encoding::Encoding::Any).unwrap();
    assert_eq!(
        out_gz.headers().get("accept-encoding").unwrap(),
        "gzip, deflate",
        "只收 gzip/deflate 的客户端发这两档"
    );

    let r2 = req("https://github.com/a", None);
    let out2 = upstream_request(&r2, "github.com", crate::server::encoding::Encoding::Any).unwrap();
    assert!(
        out2.headers().get("accept-encoding").is_none(),
        "未声明的客户端应回身份编码"
    );

    let r3 = req("https://raw.githubusercontent.com/a", None);
    let out3 = upstream_request(
        &r3,
        "raw.githubusercontent.com",
        crate::server::encoding::Encoding::Any,
    )
    .unwrap();
    assert!(
        out3.headers().get("accept-encoding").is_none(),
        "非嗅探 host 不添加"
    );
}

/// 仅纯 CDN 域剥凭据。
#[test]
fn credentials_stripped_only_on_pure_cdn_hosts() {
    assert!(strip_credentials("github.githubassets.com"));
    assert!(strip_credentials("githubassets.com"));
    assert!(strip_credentials("foo.github.io"));
    assert!(strip_credentials("github.io"));
    assert!(!strip_credentials("raw.githubusercontent.com"), "私有 raw 靠 Cookie");
    assert!(!strip_credentials("avatars.githubusercontent.com"));
    assert!(!strip_credentials("codeload.github.com"), "私有压缩包靠 Cookie");
    assert!(!strip_credentials("github.com"), "会话域更不能剥");
}


/// 仅发过 br 且返回已知编码时更新结论。
#[test]
fn infer_encoding_only_when_br_offered() {
    use crate::server::encoding::Encoding;
    // 发送全档时四种编码都记录。
    assert_eq!(
        infer_encoding(Some("br, zstd, gzip, deflate"), Some("br")),
        Some(Encoding::Br)
    );
    assert_eq!(
        infer_encoding(Some("br, zstd, gzip, deflate"), Some("zstd")),
        Some(Encoding::Zstd)
    );
    assert_eq!(
        infer_encoding(Some("br, zstd, gzip, deflate"), Some("gzip")),
        Some(Encoding::Gzip)
    );
    assert_eq!(
        infer_encoding(Some("br, zstd, gzip, deflate"), Some("deflate")),
        Some(Encoding::Deflate)
    );
    // 无压缩头或 identity 不更新结论。
    assert_eq!(
        infer_encoding(Some("br, zstd, gzip, deflate"), None),
        None,
        "没回压缩头不能证明上游不压缩"
    );
    assert_eq!(
        infer_encoding(Some("br, zstd, gzip, deflate"), Some("identity")),
        None,
        "identity 可能是链路剥编码，不下结论"
    );
    // 清单外编码不更新结论。
    assert_eq!(infer_encoding(Some("br, gzip"), Some("zstd")), None);
    // 未发 br 时不更新结论。
    assert_eq!(infer_encoding(Some("gzip"), Some("gzip")), None);
    assert_eq!(infer_encoding(None, Some("br")), None);
}

/// 按压缩标记生成 accept-encoding。
#[test]
fn upstream_request_uses_encoding_mark() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::runtime::clear_encoding_table();
    let r = req("https://githubassets.example/a.js", Some("gzip, deflate, br, zstd"));
    // 未知且客户端全收时发送四档。
    let out = upstream_request(&r, "githubassets.example", crate::server::encoding::Encoding::Any).unwrap();
    assert_eq!(
        out.headers().get("accept-encoding").unwrap(),
        "br, zstd, gzip, deflate"
    );
    // 标记 gzip 时单发 gzip。
    let out = upstream_request(&r, "githubassets.example", crate::server::encoding::Encoding::Gzip).unwrap();
    assert_eq!(out.headers().get("accept-encoding").unwrap(), "gzip");
    // 标记 zstd 时单发 zstd。
    let out = upstream_request(&r, "githubassets.example", crate::server::encoding::Encoding::Zstd).unwrap();
    assert_eq!(out.headers().get("accept-encoding").unwrap(), "zstd");
    // 无交集时不写 accept-encoding。
    let r_gz = req("https://githubassets.example/a.js", Some("gzip"));
    let out = upstream_request(&r_gz, "githubassets.example", crate::server::encoding::Encoding::Br).unwrap();
    assert!(out.headers().get("accept-encoding").is_none());
    crate::runtime::clear_encoding_table();
}
