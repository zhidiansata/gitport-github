use super::*;

/// 仅 github.com 的 /raw/ 3xx 跳转静音。
#[test]
fn raw_redirect_log_suppression_boundaries() {
    use http::StatusCode;
    let raw = "/ziyuanhuishequ/release-downloader/raw/main/screenshots/routes.png";
    assert!(is_raw_redirect("github.com", StatusCode::FOUND, raw));
    assert!(is_raw_redirect("github.com", StatusCode::MOVED_PERMANENTLY, raw));
    assert!(is_raw_redirect("github.com", StatusCode::FOUND, "/o/r/raw/main/x.png?v=1"));
    // 非 3xx 不静音。
    assert!(!is_raw_redirect("github.com", StatusCode::OK, raw));
    assert!(!is_raw_redirect("github.com", StatusCode::NOT_FOUND, raw));
    // 非 github.com 域不静音。
    assert!(!is_raw_redirect("raw.githubusercontent.com", StatusCode::FOUND, raw));
    // 非 /raw/ 路径不静音。
    assert!(!is_raw_redirect("github.com", StatusCode::FOUND, "/login?return_to=/x"));
    assert!(!is_raw_redirect("github.com", StatusCode::FOUND, "/o/r/blob/main/raw-data.png"));
    assert!(!is_raw_redirect("github.com", StatusCode::FOUND, "/raw"));
}

#[test]
fn telemetry_paths_intercepted_only() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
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

/// 断开提示同 host 只留首条。
#[test]
fn client_gone_log_is_first_per_host() {
    let a = quiet::first_time("client-gone", "gone-a.test");
    let again = quiet::first_time("client-gone", "gone-a.test");
    let b = quiet::first_time("client-gone", "gone-b.test");
    assert!(a, "首次应出声");
    assert!(!again, "同 host 第二次不再刷");
    assert!(b, "另一个 host 仍能出声");
    // 隧道解密使用独立 tag。
    assert!(quiet::first_time("tunnel", "gone-a.test"));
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
        .body(upstream::empty_body())
        .unwrap();
    let alias = codeload_alias_host("github.com", req.uri().path()).unwrap();
    let out = upstream::upstream_request(&req, alias).unwrap();
    assert_eq!(
        out.uri().to_string(),
        "https://codeload.github.com/zhidian-cmd/gitport-github/zip/refs/heads/main"
    );
}

/// 复用失败日志区分超时与断链。
#[test]
fn reuse_failure_text_keeps_timeout_and_broken_conn_apart() {
    use crate::server::upstream::ERR_BUDGET_TIMEOUT;
    let lines: std::sync::Arc<Mutex<Vec<String>>> = Default::default();
    let log: LogFn = {
        let l = lines.clone();
        std::sync::Arc::new(move |s: &str| l.lock().unwrap().push(s.to_string()))
    };
    crate::server::mitm::quiet::note_reuse_failure(
        &log,
        "rfx-timeout.test",
        "1.2.3.4",
        ERR_BUDGET_TIMEOUT,
        Duration::from_secs(4),
    );
    crate::server::mitm::quiet::note_reuse_failure(
        &log,
        "rfx-broken.test",
        "1.2.3.5",
        "h2 发送: connection closed",
        Duration::from_secs(8),
    );
    let got = lines.lock().unwrap();
    assert_eq!(got.len(), 2, "两条首条失败都应留痕: {got:?}");
    assert!(got[0].contains("响应超时(4s) 放弃复用"), "实际: {}", got[0]);
    assert!(
        got[1].contains("连接已断(h2 发送: connection closed)"),
        "实际: {}",
        got[1]
    );
}

/// 出口不改写 cache-control，上游策略原样透传。
#[test]
fn write_upstream_preserves_cache_control() {
    let log: LogFn = std::sync::Arc::new(|_| {});
    let mk = |cc: &str| {
        hyper::Response::builder()
            .status(200)
            .header("cache-control", cc)
            .body(upstream::full_body(Bytes::from_static(b"js")))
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
