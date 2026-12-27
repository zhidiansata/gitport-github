//! 库存层钉子：roundtrip 与收录门 / 夹层分流 / LRU 淘汰保新 / 在途合并 / 命中刷新访问时间 / TTL；每个用例独立临时缓存库，全局状态用例共用一把锁串行。

use super::*;
use super::super::cache_db;
use super::super::tmpdir;
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::sync::MutexGuard;

/// 把某条 meta.accessed_at 拨回一小时前，构造“旧条目”供 LRU 用例使用。
fn backdate(url: &str) {
    let past = crate::util::now_ms().saturating_sub(3600 * 1000);
    cache_db::test_support::test_set_accessed(url, past);
}

fn own_dir(tag: &str) -> (std::path::PathBuf, MutexGuard<'static, ()>) {
    let guard = tmpdir::dir_guard();
    let dir = tmpdir::fresh_dir("gitport_store_", tag);
    cache_db::test_support::init_test(&dir);
    (dir, guard)
}

fn cleanup(dir: &std::path::Path) {
    cache_db::shutdown();
    let _ = std::fs::remove_dir_all(dir);
}

fn js_hdrs() -> Vec<Vec<String>> {
    vec![vec![
        "content-type".to_string(),
        "application/javascript".to_string(),
    ]]
}

fn html_hdrs() -> Vec<Vec<String>> {
    vec![vec!["content-type".to_string(), "text/html".to_string()]]
}

/// roundtrip：200+js 收、html 不收、404 不收、未知的当 miss。
#[test]
fn roundtrip_and_gate() {
    let (dir, _g) = own_dir("rt");
    let _ = put("https://x/a.js", "github.githubassets.com", 200, &js_hdrs(), b"body-a");
    let (hit, ts) = take("https://x/a.js", true).expect("入库应命中");
    assert_eq!(hit.status, 200);
    assert_eq!(hit.body, &b"body-a"[..]);
    assert!(hit.hdrs.iter().any(|p| p[0] == "content-type"));
    assert_ne!(ts, 0, "时间戳应随命中传出（供取判过期）");

    let _ = put("https://x/err.html", "github.githubassets.com", 200, &html_hdrs(), b"<html/>");
    assert!(take("https://x/err.html", true).is_none(), "text/html 200 是错误页不收");

    let _ = put("https://x/gone.js", "github.githubassets.com", 404, &js_hdrs(), b"");
    assert!(take("https://x/gone.js", true).is_none(), "非 200 不收");

    assert!(take("https://x/never", true).is_none(), "未知 URL 当 miss");
    cleanup(&dir);
}

/// viewscreen 按资产待遇：js 过类型门入库可命中；text/html 200 是错误页被类型门拒收。
#[test]
fn viewscreen_is_treated_as_assets() {
    let (dir, _g) = own_dir("viewscreen");
    let url = "https://viewscreen.githubusercontent.com/static/assets/7139-928d6cf.js";
    let _ = put(url, "viewscreen.githubusercontent.com", 200, &js_hdrs(), b"js-body");
    let (hit, _at) = take(url, true).expect("viewscreen 的 js 应入库命中");
    assert_eq!(hit.body, &b"js-body"[..]);

    let html_url = "https://viewscreen.githubusercontent.com/static/placeholder";
    let _ = put(
        html_url,
        "viewscreen.githubusercontent.com",
        200,
        &html_hdrs(),
        b"<html>placeholder</html>",
    );
    assert!(take(html_url, true).is_none(), "viewscreen 的 text/html 200 是错误页，类型门必须拒收");
    cleanup(&dir);
}

/// 夹层分流：assets/ 大夹下三域名子夹，worker 路径从首页 keep 里拆出来，其余 github.com 路径仍是首页。
#[test]
fn shelf_split_by_host_and_path() {
    assert_eq!(shelf_of("github.githubassets.com", "/assets/x.js"), "assets/githubassets");
    assert_eq!(shelf_of("viewscreen.githubusercontent.com", "/static/a.js"), "assets/viewscreen");
    assert_eq!(shelf_of("github.com", "/assets-cdn/worker/chunk.js"), "assets/github");
    assert_eq!(shelf_of("github.com", "/assets-cdn/worker/chunk.js?v=1"), "assets/github");
    assert_eq!(shelf_of("github.com", "/"), "keep");
    assert_eq!(shelf_of("github.com", "/features"), "keep");
    assert_eq!(shelf_of("github.githubassets.com", "/assets/app.js"), "assets/githubassets");
    assert_eq!(shelf_of("github.githubassets.com", "/assets/mona.gif"), "assets/githubassets");
    assert_eq!(shelf_of("avatars.githubusercontent.com", "/u/1"), "keep");
}

/// 容量配置集中表：三个独立 shelf 上限（githubassets 15MiB / viewscreen 1.5MiB / github 100KiB），keep 不在容量表。
#[test]
fn shelf_caps_are_centralized() {
    assert_eq!(SHELVES.len(), 3);
    // 覆盖值关闭时读默认表：直接核对常量表（不受其他用例 STORE_CAP_OVERRIDE 影响）。
    assert!(SHELVES.contains(&("assets/githubassets", 15 * 1024 * 1024)));
    assert!(SHELVES.contains(&("assets/viewscreen", 1536 * 1024)));
    assert!(SHELVES.contains(&("assets/github", 100 * 1024)));
    assert!(!SHELVES.iter().any(|(s, _)| *s == "keep"));
}

/// 图片不再入库：即使直接调 put，githubassets 的 gif 也被资产类型门拒收。
#[test]
fn githubassets_gif_rejected_by_asset_gate() {
    let (dir, _g) = own_dir("gmedia");
    let gif = "https://github.githubassets.com/assets/mona-loading-default-c3c7aad1282f.gif";
    let gif_hdrs = vec![vec!["content-type".to_string(), "image/gif".to_string()]];
    assert!(put(gif, "github.githubassets.com", 200, &gif_hdrs, b"gif-body").is_err());
    assert!(take(gif, true).is_none(), "图片不得入库命中");
    cleanup(&dir);
}

/// 主站 worker 按资产待遇：js 过类型门入库可命中，text/html 被类型门拒收；非 worker 的 github.com 路径（首页）不过门。
#[test]
fn worker_is_treated_as_assets() {
    let (dir, _g) = own_dir("worker");
    let js = "https://github.com/assets-cdn/worker/chunk-11852-a1b2c3d4.js";
    let _ = put(js, "github.com", 200, &js_hdrs(), b"worker-js");
    let (hit, _) = take(js, true).expect("worker 的 js 应入库命中");
    assert_eq!(hit.body, &b"worker-js"[..]);

    let html = "https://github.com/assets-cdn/worker/page";
    let _ = put(html, "github.com", 200, &html_hdrs(), b"<html/>");
    assert!(take(html, true).is_none(), "worker 的 text/html 200 是错误页，类型门必须拒收");

    let kind_assets = super::kind("github.com", "/assets-cdn/worker/chunk.js");
    assert!(matches!(kind_assets, Some(super::Kind::Assets)), "worker 行必须走 Assets 分片拉法");
    let kind_home = super::kind("github.com", "/");
    assert!(matches!(kind_home, Some(super::Kind::Home)), "首页仍走 Home 随请求行");
    cleanup(&dir);
}

/// 超量淘汰（事件驱动、写线程同事务）：存入库后台账超限当场删——按时间戳从旧到新、删到留余量。
#[test]
fn lru_eviction_keeps_recent() {
    let (dir, _g) = own_dir("lru");
    STORE_CAP_OVERRIDE.store(3_000, Ordering::Relaxed);
    let _ = put("https://x/old.js", "github.githubassets.com", 200, &js_hdrs(), &[b'a'; 1_000]);
    backdate("https://x/old.js"); // 保证 oldest 地位
    let _ = put("https://x/mid.js", "github.githubassets.com", 200, &js_hdrs(), &[b'b'; 1_000]);
    let _ = put("https://x/new.js", "github.githubassets.com", 200, &js_hdrs(), &[b'c'; 1_000]); // 越界：put 内当场淘汰
    assert!(take("https://x/old.js", true).is_none(), "最旧应被淘汰");
    assert!(take("https://x/mid.js", true).is_some(), "次新必须留住");
    assert!(take("https://x/new.js", true).is_some(), "最新必须留住");
    STORE_CAP_OVERRIDE.store(0, Ordering::Relaxed);
    cleanup(&dir);
}

/// 在途合并：begin 原子原语——首者 Started、后来者 Joined 同一份；finish 后订阅者收到结果、摘牌。
#[tokio::test]
async fn pending_merge_and_finish() {
    let (dir, _g) = own_dir("pend");
    let (rx1, first) = begin("https://x/inflight.js");
    assert!(first, "首者应是 Started");
    let (rx2, joined) = begin("https://x/inflight.js");
    assert!(!joined, "后来者应是 Joined");
    assert!(begin("https://x/other.js").1);

    let c = Cached {
        status: 200,
        hdrs: js_hdrs(),
        body: Bytes::from_static(b"payload"),
    };
    finish("https://x/inflight.js", Ok(c.clone()));
    for rx in [rx1, rx2] {
        let got = wait(rx).await.expect("订阅者应收到结果");
        let got = got.expect("结果应为 Ok");
        assert_eq!(got.body, c.body);
    }
    assert!(begin("https://x/inflight.js").1, "收尾后摘牌");
    cleanup(&dir);
}

/// 命中资产：取命中先记 TOUCH（不直接写库），写线程批量刷新后 meta.accessed_at 才更新；首页命中不刷新访问时间。
#[test]
fn hit_marks_touch_before_select_and_batch_flush_updates_ts() {
    let (dir, _g) = own_dir("touch");
    let url = "https://github.githubassets.com/assets/t.js";
    let _ = put(url, "github.githubassets.com", 200, &js_hdrs(), b"t");
    backdate(url);
    let before = cache_db::test_support::test_accessed_at(url).unwrap();
    take(url, true).expect("应命中");
    cache_db::test_support::flush_touch_now();
    let after = cache_db::test_support::test_accessed_at(url).unwrap();
    assert!(after > before, "命中后批量刷新应把 accessed_at 刷到现在");

    // 首页：命中不记 TOUCH，accessed_at 保持不变（过期只看入库时间）。
    let home = "https://github.com/";
    let _ = put(home, "github.com", 200, &html_hdrs(), b"<html></html>");
    let stale = crate::util::now_ms().saturating_sub(3600 * 1000);
    cache_db::test_support::test_set_accessed(home, stale);
    take(home, false).expect("首页应命中");
    cache_db::test_support::flush_touch_now();
    assert_eq!(cache_db::test_support::test_accessed_at(home).unwrap(), stale, "首页命中不得刷新访问时间");
    cleanup(&dir);
}

/// 过期判定钉子：首页 7 天；时间戳读不到（0）保守按不过期。
#[test]
fn ttl_boundaries() {
    let min = 60 * 1000u64;
    let day = 24 * 60 * min;
    assert!(!is_expired(1, 1 + 7 * day - min), "首页 7 天内不过期");
    assert!(is_expired(1, 1 + 7 * day + 1), "首页超 7 天过期");
    assert!(!is_expired(0, u64::MAX), "无时间戳不过期");
}

/// take 级时间戳钉子：命中返回 meta 时间戳供调用方判过期；过期条目照样交旧（先顶上）。
#[test]
fn take_returns_timestamp_and_serves_stale() {
    let (dir, _g) = own_dir("ttl");
    let url = "https://github.com/";
    let _ = put(url, "github.com", 200, &html_hdrs(), b"<html></html>");
    // 时间戳拨旧 8 天（首页保鲜期 7 天，已过期）。
    let stale_ms = crate::util::now_ms().saturating_sub(8 * 24 * 3600 * 1000);
    cache_db::test_support::test_set_accessed(url, stale_ms);
    cache_db::test_support::test_set_created(url, stale_ms);
    let (hit, ts) = take(url, false).expect("过期条目照样交旧（先顶上）");
    assert_eq!(hit.body, &b"<html></html>"[..]);
    assert!((ts as i64 - stale_ms as i64).abs() < 5000, "返回的时间戳应等于 meta.access_at");
    assert!(is_expired(ts, crate::util::now_ms()), "8 天前应判过期");
    cleanup(&dir);
}

/// 拉取任务 panic 时也要摘牌并通知等待者，不能把同 URL 永久楔死。
#[tokio::test]
async fn fetch_panic_finishes_pending_and_returns_502() {
    async fn panicking_fetch(
        _url: String,
        _log: crate::util::LogFn,
    ) -> Result<Cached, String> {
        panic!("simulated fetch panic");
    }
    let log: crate::util::LogFn = std::sync::Arc::new(|_| {});
    let host = "github.githubassets.com";
    let path = "/assets/panic-pending.js";
    let url = format!("https://{host}{path}");
    let fut = serve_via(&log, host, path, panicking_fetch);
    let res = tokio::time::timeout(std::time::Duration::from_secs(2), fut)
        .await
        .expect("panic 后等待者必须被唤醒");
    let resp = res.err().expect("拉取异常应按失败返回");
    assert_eq!(resp.status(), axum::http::StatusCode::BAD_GATEWAY);
    assert!(
        !PENDING.lock().unwrap_or_else(|e| e.into_inner()).contains_key(&url),
        "异常收尾后登记必须清掉"
    );
}

/// 正文编码识别：四档压缩各归各位，其余（含 identity/bogus）当明文。
#[test]
fn body_encoding_maps_four_codecs() {
    assert_eq!(super::body_encoding("gzip"), "gzip");
    assert_eq!(super::body_encoding("BR"), "br");
    assert_eq!(super::body_encoding(" zstd "), "zstd");
    assert_eq!(super::body_encoding("Deflate"), "deflate");
    assert_eq!(super::body_encoding("identity"), "identity");
    assert_eq!(super::body_encoding("bogus"), "identity");
}