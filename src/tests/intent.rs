//! 分诊表测试与固定夹具。

use super::{intent_of, Intent};
use crate::resolver::IntentRow;

/// 测试固定分诊表行。
pub(crate) fn fixture_rows() -> Vec<IntentRow> {
    let row = |intent: &str, pats: &[&str]| IntentRow {
        intent: intent.to_string(),
        patterns: pats.iter().map(|s| s.to_string()).collect(),
    };
    vec![
        row(
            "intercept",
            &[
                "collector.github.com",
                "alive.github.com",
                "ads.pixiv.net",
                "api.github.com/_private/browser/*",
            ],
        ),
        row(
            "download",
            &[
                "codeload.github.com",
                "objects.githubusercontent.com",
                "release-assets.githubusercontent.com",
                "github.com/*/releases/download/*",
            ],
        ),
        row(
            "cache",
            &[
                "github.com/",
                "github.com/assets-cdn/worker/*",
                "viewscreen.githubusercontent.com/*.{asset}",
                "github.githubassets.com/*.{asset}",
            ],
        ),
        row(
            "shard",
            &[
                "*.pximg.net/*",
                "www.pixiv.net/*.{media}",
                "www.pixiv.net/*.{asset}",
                "embed.pixiv.net/*.{media}",
                "embed.pixiv.net/*.{asset}",
                "*.{media}",
                "camo.githubusercontent.com",
                "avatars.githubusercontent.com",
                "user-images.githubusercontent.com",
                "private-user-images.githubusercontent.com",
                "media.githubusercontent.com",
                "raw.githubusercontent.com",
            ],
        ),
    ]
}

/// 安装固定分诊表，调用方须持 TEST_LOCK。
pub(crate) fn install_fixture() {
    super::install_rows(fixture_rows());
}

#[test]
fn intercept_hits() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    assert_eq!(intent_of("collector.github.com", "/x"), Some(Intent::Intercept));
    assert_eq!(intent_of("alive.github.com", "/"), Some(Intent::Intercept));
    assert_eq!(intent_of("ads.pixiv.net", "/any"), Some(Intent::Intercept));
    // 通配遥测端点前缀。
    assert_eq!(
        intent_of("api.github.com", "/_private/browser/errors"),
        Some(Intent::Intercept)
    );
    assert_eq!(intent_of("api.github.com", "/graphql"), None);
}

#[test]
fn download_hits() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    assert_eq!(
        intent_of("codeload.github.com", "/o/r/zip/main"),
        Some(Intent::Download)
    );
    assert_eq!(
        intent_of("objects.githubusercontent.com", "/x"),
        Some(Intent::Download)
    );
    assert_eq!(
        intent_of("release-assets.githubusercontent.com", "/x"),
        Some(Intent::Download)
    );
    // 图片 CDN 归分片键。
    assert_eq!(
        intent_of("user-images.githubusercontent.com", "/x.png"),
        Some(Intent::Shard)
    );
}

#[test]
fn cache_hits() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    // 首页精确匹配。
    assert_eq!(intent_of("github.com", "/"), Some(Intent::Cache));
    assert_eq!(intent_of("github.com", ""), Some(Intent::Cache));
    // worker 资产通配。
    assert_eq!(
        intent_of("github.com", "/assets-cdn/worker/chunk-11852-7a9b.js"),
        Some(Intent::Cache)
    );
    // githubassets 资产归缓存，图片归分片。
    assert_eq!(
        intent_of("github.githubassets.com", "/assets/app.js"),
        Some(Intent::Cache)
    );
    assert_eq!(
        intent_of("github.githubassets.com", "/assets/mona.gif"),
        Some(Intent::Shard)
    );
    // viewscreen 资产走缓存，页面与埋点直连。
    assert_eq!(
        intent_of("viewscreen.githubusercontent.com", "/static/a.mermaid.js"),
        Some(Intent::Cache)
    );
    assert_eq!(intent_of("viewscreen.githubusercontent.com", "/markdown/mermaid"), None);
}

#[test]
fn query_stripped_before_match() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    // 剥掉带凭据查询串后仍命中同一键。
    assert_eq!(
        intent_of("github.githubassets.com", "/assets/x.js?token=abc&X-Amz-Signature=deadbeef"),
        Some(Intent::Cache)
    );
    // 带 query 的首页仍命中。
    assert_eq!(intent_of("github.com", "/?tab=repos"), Some(Intent::Cache));
}

#[test]
fn shard_hits_github_images() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    // 图片域归分片，不进缓存。
    assert_eq!(intent_of("avatars.githubusercontent.com", "/u/1?s=40"), Some(Intent::Shard));
    assert_eq!(intent_of("camo.githubusercontent.com", "/abcdef"), Some(Intent::Shard));
    assert_eq!(intent_of("raw.githubusercontent.com", "/o/r/main/a.png"), Some(Intent::Shard));
    assert_eq!(intent_of("user-images.githubusercontent.com", "/x.gif?token=1"), Some(Intent::Shard));
    // 媒体后缀归分片。
    assert_eq!(intent_of("example.com", "/a/b/c.WEBP?token=x"), Some(Intent::Shard));
    assert_eq!(intent_of("example.com", "/a/b/c.js"), None);
}

#[test]
fn shard_hits_pixiv_image_and_asset() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    // 图片 CDN 全域归分片。
    assert_eq!(intent_of("i.pximg.net", "/img-master/img/2024/01/01/x_p0.jpg"), Some(Intent::Shard));
    assert_eq!(intent_of("s.pximg.net", "/img/illust/123.png"), Some(Intent::Shard));
    // 主站与嵌入页按后缀分诊并忽略查询串。
    assert_eq!(intent_of("www.pixiv.net", "/img/illust/123.jpg?token=x"), Some(Intent::Shard));
    assert_eq!(intent_of("www.pixiv.net", "/assets/x.WEBP"), Some(Intent::Shard));
    assert_eq!(intent_of("www.pixiv.net", "/assets/app.js?v=1"), Some(Intent::Shard));
    assert_eq!(intent_of("embed.pixiv.net", "/fonts/x.woff2"), Some(Intent::Shard));
}

#[test]
fn shard_spares_pixiv_pages_and_github() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    // pixiv 首页与接口直连。
    assert_eq!(intent_of("www.pixiv.net", "/"), None);
    assert_eq!(intent_of("www.pixiv.net", "/ajax/user/illusts"), None);
    assert_eq!(intent_of("embed.pixiv.net", "/"), None);
    // 广告遥测归拦截键。
    assert_eq!(intent_of("ads.pixiv.net", "/any"), Some(Intent::Intercept));
    // GitHub 图片归分片，资产归缓存。
    assert_eq!(intent_of("camo.githubusercontent.com", "/x.png"), Some(Intent::Shard));
    assert_eq!(intent_of("github.githubassets.com", "/assets/x.js"), Some(Intent::Cache));
}

#[test]
fn miss_goes_direct() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install_fixture();
    assert_eq!(intent_of("github.com", "/features"), None);
    assert_eq!(intent_of("example.com", "/"), None);
    assert_eq!(intent_of("api.github.com", "/graphql"), None);
}

/// 分诊表从 routes.json 装载，换表即时生效。
#[test]
fn intent_follows_loaded_table() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    use crate::resolver::IntentRow;
    // 默认表将 collector 归拦截，release 下载优先转交。
    install_fixture();
    assert_eq!(intent_of("collector.github.com", "/x"), Some(Intent::Intercept));
    assert_eq!(
        intent_of("github.com", "/owner/repo/releases/download/v1/file.zip"),
        Some(Intent::Download),
        "release 下载须先于 github.com/ 缓存键命中"
    );
    // 换成 collector 归缓存的表。
    crate::server::mitm::intent::install_rows(vec![IntentRow {
        intent: "cache".into(),
        patterns: vec!["collector.github.com".into()],
    }]);
    assert_eq!(intent_of("collector.github.com", "/x"), Some(Intent::Cache));
    assert_eq!(intent_of("codeload.github.com", "/x"), None, "非表内域名落直连");
    // 恢复默认表。
    super::install_rows(fixture_rows());
    assert_eq!(intent_of("collector.github.com", "/x"), Some(Intent::Intercept));
}
