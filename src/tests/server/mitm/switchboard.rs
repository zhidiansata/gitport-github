//! 总机测试：缓存门与分片门的行限定。

use crate::server::mitm::intent::{intent_of, Intent};
use crate::server::mitm::switchboard::shard_gate_open;
use http::{HeaderMap, Method};

/// 命中缓存键即归缓存机构。
fn cache_row_open(host: &str, path: &str) -> bool {
    intent_of(host, path) == Some(Intent::Cache)
}

/// 仅普通 GET 过分片门。
#[test]
fn shard_gate_only_plain_get() {
    let mut ranged = HeaderMap::new();
    ranged.insert("range", "bytes=0-1023".parse().unwrap());
    assert!(shard_gate_open(&Method::GET, &HeaderMap::new()));
    assert!(!shard_gate_open(&Method::GET, &ranged));
    assert!(!shard_gate_open(&Method::HEAD, &HeaderMap::new()));
    assert!(!shard_gate_open(&Method::POST, &HeaderMap::new()));
}

/// github.com 首页剥查询串后命中缓存。
#[test]
fn home_row_limit_is_literal() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    crate::server::mitm::intent::install_rows(crate::resolver::intent_rows());
    assert!(cache_row_open("github.com", "/"));
    // 剥掉查询串后仍是首页。
    assert!(cache_row_open("github.com", "/?tab=repos"));
    assert!(!cache_row_open("github.com", "/features"));
    assert!(!cache_row_open("github.com", "/octocat/repo"));
}

/// worker 资产前缀进缓存。
#[test]
fn worker_row_limit_is_prefix() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    crate::server::mitm::intent::install_rows(crate::resolver::intent_rows());
    assert!(cache_row_open(
        "github.com",
        "/assets-cdn/worker/chunk-11852-7a9b1ab3dfff51fa.js"
    ));
    assert!(cache_row_open(
        "github.com",
        "/assets-cdn/worker/chunk.js?v=1"
    ));
    assert!(!cache_row_open("github.com", "/assets-cdn/worker"));
    assert!(!cache_row_open("github.com", "/assets-cdn/other/x.js"));
    assert!(!cache_row_open("github.com", "/assets-cdn/workerx/x.js"));
}

/// viewscreen 资产后缀进缓存，端点不进。
#[test]
fn viewscreen_row_limit_is_asset_suffix() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    crate::server::mitm::intent::install_rows(crate::resolver::intent_rows());
    assert!(cache_row_open(
        "viewscreen.githubusercontent.com",
        "/static/assets/mermaidMarkdown-20b4b27c.js"
    ));
    assert!(cache_row_open(
        "viewscreen.githubusercontent.com",
        "/static/assets/mermaid-20b4b27c.CSS"
    ));
    assert!(cache_row_open(
        "viewscreen.githubusercontent.com",
        "/static/fonts/mono.woff2?raw=1"
    ));
    assert!(!cache_row_open(
        "viewscreen.githubusercontent.com",
        "/markdown/mermaid?docs_host=https%3A%2F%2Fdocs.github.com&color_mode=light"
    ));
    assert!(!cache_row_open("viewscreen.githubusercontent.com", "/render"));
    // query 中的扩展名不算。
    assert!(!cache_row_open(
        "viewscreen.githubusercontent.com",
        "/markdown/mermaid?render=x.js"
    ));
}

/// 图片域归分片，githubassets 资产仍进缓存。
#[test]
fn image_domains_are_shard_not_cache() {
    use crate::server::mitm::intent::{intent_of, Intent};
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    crate::server::mitm::intent::install_rows(crate::resolver::intent_rows());
    assert!(!cache_row_open("camo.githubusercontent.com", "/anything/noext"));
    assert_eq!(
        intent_of("camo.githubusercontent.com", "/anything/noext"),
        Some(Intent::Shard)
    );
    assert_eq!(
        intent_of("raw.githubusercontent.com", "/o/r/main.c"),
        Some(Intent::Shard)
    );
    assert!(cache_row_open("github.githubassets.com", "/assets/x.js"));
    assert!(!cache_row_open("github.githubassets.com", "/assets/x.png"));
}
