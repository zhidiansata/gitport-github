use super::*;

/// 请求日志只留 4xx/5xx；遥测与库存命中任何状态都不打。
#[test]
fn request_log_only_keeps_failures() {
    use http::StatusCode;
    assert!(!should_log_request("direct", StatusCode::OK));
    assert!(!should_log_request("direct", StatusCode::FOUND));
    assert!(should_log_request("direct", StatusCode::NOT_FOUND));
    assert!(should_log_request("stream", StatusCode::UNAUTHORIZED));
    assert!(should_log_request("shard", StatusCode::BAD_GATEWAY));
    assert!(!should_log_request("download", StatusCode::NO_CONTENT));
    assert!(!should_log_request("telemetry", StatusCode::SERVICE_UNAVAILABLE));
    assert!(!should_log_request("store", StatusCode::INTERNAL_SERVER_ERROR));
}

#[test]
fn telemetry_paths_intercepted_only() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    use crate::server::mitm::intent::{intent_of, Intent};
    crate::server::mitm::intent::intent_tests::install_fixture();
    let is_telemetry = |host: &str, path: &str| intent_of(host, path) == Some(Intent::Intercept);
    assert!(is_telemetry(
        "api.github.com",
        "/_private/browser/rum?ddforward=x"
    ));
    assert!(is_telemetry("api.github.com", "/_private/browser/errors"));
    assert!(is_telemetry("collector.github.com", "/"));
    assert!(is_telemetry("alive.github.com", "/"));
    assert!(!is_telemetry("api.github.com", "/graphql"));
    assert!(!is_telemetry("api.github.com", "/search/suggestions"));
    assert!(!is_telemetry("github.com", "/_private/browser/rum"));
}

#[test]
fn stream_decision_contract() {
    use upstream::MAX_REPLAY_BODY;
    assert_eq!(
        stream_decision(
            &Method::POST,
            "/fastgh/fgit.git/git-receive-pack",
            Some(100)
        ),
        Some("git 智能协议")
    );
    assert_eq!(
        stream_decision(&Method::POST, "/fastgh/fgit.git/git-upload-pack", None),
        Some("git 智能协议")
    );
    assert_eq!(
        stream_decision(
            &Method::GET,
            "/fastgh/fgit.git/info/refs?service=git-receive-pack",
            None
        ),
        None
    );
    assert_eq!(
        stream_decision(
            &Method::PUT,
            "/some/upload",
            Some(MAX_REPLAY_BODY as u64 + 1)
        ),
        Some("声明超限")
    );
    assert_eq!(
        stream_decision(&Method::POST, "/api/x", Some(MAX_REPLAY_BODY as u64)),
        None
    );
    assert_eq!(stream_decision(&Method::POST, "/api/x", None), None);
    assert_eq!(stream_decision(&Method::GET, "/x", Some(u64::MAX)), None);
    assert_eq!(stream_decision(&Method::HEAD, "/x", Some(u64::MAX)), None);
}

/// 只识别客户端断开类文案。
#[test]
fn client_gone_text_only_matches_disconnects() {
    assert!(client_gone_text("error writing a body to connection"));
    assert!(client_gone_text("broken pipe (os error 32)"));
    assert!(client_gone_text("connection reset by peer"));
    assert!(client_gone_text("connection closed before message completed"));
    // 代理或协议真错误仍记录。
    assert!(!client_gone_text("http2 handshake failed: unexpected frame"));
    assert!(!client_gone_text("TLS alert received"));
    assert!(!client_gone_text("service task panicked"));
}

/// 只识别 codeload 死路径，不误伤普通路径。
#[test]
fn codeload_alias_path_only_matches_kicked_back_zip() {
    assert!(codeload_alias_host(
        "github.com",
        "/zhidian-cmd/gitport-github/zip/refs/heads/main"
    )
    .is_some());
    assert!(codeload_alias_host("github.com", "/o/r/tar.gz/refs/tags/v1").is_some());
    assert!(codeload_alias_host(
        "github.com",
        "/zhidian-cmd/gitport-github/archive/refs/heads/main.zip"
    )
    .is_none());
    assert!(codeload_alias_host("github.com", "/o/r/zipball/main").is_none());
    assert!(codeload_alias_host("github.com", "/o/r/zip").is_none());
    assert!(codeload_alias_host("github.com", "/").is_none());
}

/// github.com 死路径转发到 codeload。
#[test]
fn codeload_alias_rewrites_host_keeps_path() {
    assert_eq!(
        codeload_alias_host("github.com", "/zhidian-cmd/gitport-github/zip/refs/heads/main"),
        Some("codeload.github.com")
    );
    assert_eq!(
        codeload_alias_host("github.com", "/o/r/tar.gz/refs/tags/v1"),
        Some("codeload.github.com")
    );
    // 其他域与正常 archive 不触发。
    assert_eq!(
        codeload_alias_host("codeload.github.com", "/o/r/zip/refs/heads/main"),
        None
    );
    assert_eq!(
        codeload_alias_host("github.com", "/o/r/archive/refs/heads/main.zip"),
        None
    );
    assert_eq!(
        codeload_alias_host("raw.githubusercontent.com", "/o/r/zip/refs/heads/main"),
        None
    );

    let req = hyper::Request::builder()
        .uri("https://github.com/zhidian-cmd/gitport-github/zip/refs/heads/main")
        .body(h2client::empty_body())
        .unwrap();
    let alias = codeload_alias_host("github.com", req.uri().path()).unwrap();
    let out = upstream::upstream_request(&req, alias, crate::server::encoding::Encoding::Any).unwrap();
    assert_eq!(
        out.uri().to_string(),
        "https://codeload.github.com/zhidian-cmd/gitport-github/zip/refs/heads/main"
    );
}

/// 入口一次性装好路由身份、压缩标记与改写后的上游请求。
#[test]
fn prepare_upstream_builds_route_mark_and_encoding() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    crate::runtime::clear_encoding_table();
    crate::runtime::set_encoding_for_test("github.com", "gzip");

    let req = hyper::Request::builder()
        .method("GET")
        .uri("https://github.com/org/repo?tab=1")
        .header("accept-encoding", "br, gzip, zstd")
        .body(())
        .unwrap();
    let (route, enc, out) = prepare_upstream(&req, "github.com").unwrap();
    assert_eq!(route.key, "github.com");
    assert!(!route.content, "主站是会话域");
    assert_eq!(enc, crate::server::encoding::Encoding::Gzip, "入口读出现有压缩标记");
    assert_eq!(out.uri().to_string(), "https://github.com/org/repo?tab=1");
    assert_eq!(
        out.headers().get("accept-encoding").unwrap(),
        "gzip",
        "已按压缩标记改写为单档 gzip"
    );

    // 内容域标记与未知编码照常装包；未声明压缩能力的客户端不加头。
    let req2 = hyper::Request::builder()
        .method("HEAD")
        .uri("https://raw.githubusercontent.com/o/r/main.c")
        .body(())
        .unwrap();
    let (route2, enc2, out2) =
        prepare_upstream(&req2, "raw.githubusercontent.com").unwrap();
    assert!(route2.content, "raw 是内容域");
    assert_eq!(enc2, crate::server::encoding::Encoding::Any);
    assert!(out2.headers().get("accept-encoding").is_none());
    assert_eq!(out2.method(), http::Method::HEAD);

    // 表外域名入口就拒绝，不构造上游请求。
    assert!(prepare_upstream(&req2, "not-managed.example").is_err());
    crate::runtime::clear_encoding_table();
}

/// 出口不改写 cache-control，上游策略原样透传。
#[test]
fn write_upstream_preserves_cache_control() {
    let log: LogFn = std::sync::Arc::new(|_| {});
    let mk = |cc: &str| {
        hyper::Response::builder()
            .status(200)
            .header("cache-control", cc)
            .body(h2client::full_body(Bytes::from_static(b"js")))
            .unwrap()
    };
    let resp = write_upstream(
        &log,
        mk("public, max-age=31536000, immutable"),
        "store",
        "www.pixiv.net",
        "/a.js",
    );
    assert_eq!(
        resp.headers().get("cache-control").unwrap(),
        "public, max-age=31536000, immutable",
        "出口不再按 route/host 覆写 cache-control"
    );
    let resp = write_upstream(
        &log,
        mk("private, max-age=0, must-revalidate"),
        "direct",
        "github.com",
        "/",
    );
    assert_eq!(
        resp.headers().get("cache-control").unwrap(),
        "private, max-age=0, must-revalidate",
        "上游缓存头原样透传"
    );
}
