//! 总机钉子：缓存门的行限定——直查 intent 静态表（与生产 route_of 同一判据）：github.com 首页/worker 前缀、viewscreen 与 githubassets 资产后缀；图片域归分片。查询串先剥掉再匹配。

use crate::server::mitm::intent::{intent_of, Intent};
use crate::server::mitm::switchboard::shard_gate_open;
use http::{HeaderMap, Method};

/// 缓存门的行限定（测试本地助手）：查表命中"缓存"键即归缓存机构。
fn cache_row_open(host: &str, path: &str) -> bool {
    intent_of(host, path) == Some(Intent::Cache)
}

/// 分片门：普通 GET 过分片门；带 Range 的续传请求与非 GET 都不过，落直连。
#[test]
fn shard_gate_only_plain_get() {
    let mut ranged = HeaderMap::new();
    ranged.insert("range", "bytes=0-1023".parse().unwrap());
    assert!(shard_gate_open(&Method::GET, &HeaderMap::new()));
    assert!(!shard_gate_open(&Method::GET, &ranged));
    assert!(!shard_gate_open(&Method::HEAD, &HeaderMap::new()));
    assert!(!shard_gate_open(&Method::POST, &HeaderMap::new()));
}

/// github.com 首页行：剥掉查询串后恰好 `/` 才进缓存；带查询串的变体剥后命中首页，其余路径不进。
#[test]
fn home_row_limit_is_literal() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
    assert!(cache_row_open("github.com", "/"));
    // 查询串是凭据/状态，剥掉后仍是首页，命中缓存。
    assert!(cache_row_open("github.com", "/?tab=repos"));
    assert!(!cache_row_open("github.com", "/features"));
    assert!(!cache_row_open("github.com", "/octocat/repo"));
}

/// github.com 主站 worker 资产行：/assets-cdn/worker/ 前缀进缓存（带 query/大小写路径照进），其余 assets-cdn 子路径不进。
#[test]
fn worker_row_limit_is_prefix() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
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

/// viewscreen 行：资产后缀进缓存（大小写不敏感、query 不碍事），端点路径不进；该行只存在于 routes.json/种子表（fixture 不含 viewscreen）——自装种子，不吃别的测试装表顺序的彩票。
#[test]
fn viewscreen_row_limit_is_asset_suffix() {
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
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
    // query 里的扩展名不算。
    assert!(!cache_row_open(
        "viewscreen.githubusercontent.com",
        "/markdown/mermaid?render=x.js"
    ));
}

/// 图片域已归分片、不再进缓存行；githubassets 资产行仍按后缀进缓存。
#[test]
fn image_domains_are_shard_not_cache() {
    use crate::server::mitm::intent::{intent_of, Intent};
    let _g = crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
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
