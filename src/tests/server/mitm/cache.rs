//! 缓存测试：门控、读写、清理与交付删除逻辑。

use super::*;
use bytes::Bytes;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "gitport_cache_{}_{}_{}",
        tag,
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn js_hdrs() -> Vec<Vec<String>> {
    vec![vec![
        "content-type".to_string(),
        "application/javascript".to_string(),
    ]]
}

#[test]
fn gate_open_rules() {
    use http::Method;
    let hdrs = |cc: Option<&str>| {
        let mut h = http::HeaderMap::new();
        if let Some(c) = cc {
            h.insert("cache-control", http::HeaderValue::from_str(c).unwrap());
        }
        h
    };
    assert!(gate_open(&Method::GET, &hdrs(None)));
    assert!(!gate_open(&Method::GET, &hdrs(Some("no-cache"))));
    assert!(!gate_open(&Method::GET, &hdrs(Some("max-age=0, no-cache"))));
    assert!(gate_open(&Method::GET, &hdrs(Some("max-age=0"))));
    assert!(gate_open(&Method::GET, &hdrs(Some("no-store"))));
    let mut r = hdrs(None);
    r.insert("range", http::HeaderValue::from_static("bytes=0-1"));
    assert!(!gate_open(&Method::GET, &r));
    assert!(!gate_open(&Method::POST, &hdrs(None)));
    assert!(!gate_open(&Method::HEAD, &hdrs(None)));
}

#[test]
fn hash_name_is_stable_and_distinct() {
    let a = hash_name("https://github.githubassets.com/a.js");
    let b = hash_name("https://github.githubassets.com/a.js");
    let c = hash_name("https://github.githubassets.com/b.js");
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_eq!(a.len(), 64);
    assert!(a.chars().all(|ch| ch.is_ascii_hexdigit()));
}

#[test]
fn empty_dir_skips_lookup_and_corrupt_file_is_removed() {
    let dir = temp_dir("empty");
    let url = "https://github.githubassets.com/x.js";
    assert!(lookup_in(&dir, url).is_none(), "空目录不应命中");
    let missing = dir.join("does-not-exist");
    assert!(lookup_in(&missing, url).is_none(), "目录不存在当未命中");

    let bad = dir.join(hash_name(url));
    std::fs::write(&bad, b"not-a-cache-file").unwrap();
    assert!(lookup_in(&dir, url).is_none(), "坏文件按未命中");
    assert!(!bad.exists(), "坏文件应被顺手删除");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn save_load_roundtrip_and_remove() {
    let dir = temp_dir("roundtrip");
    let url = "https://github.githubassets.com/app.js?v=1";
    let body = b"console.log('ok');";
    save_in(&dir, url, &js_hdrs(), body).unwrap();
    let got = lookup_in(&dir, url).expect("刚写入应命中");
    assert_eq!(got.body, &body[..]);
    assert_eq!(got.hdrs, js_hdrs());
    assert_eq!(
        std::fs::read(dir.join(hash_name(url))).unwrap().len(),
        4 + serde_json::to_vec(&js_hdrs()).unwrap().len() + body.len()
    );
    remove_in(&dir, url);
    assert!(lookup_in(&dir, url).is_none(), "删除后不再命中");
    remove_in(&dir, url); // 再删不报错
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn type_gate_and_storable_rules() {
    assert!(storable(200, &js_hdrs()));
    let css = vec![vec!["content-type".into(), "text/css".into()]];
    assert!(storable(200, &css));
    let font = vec![vec!["content-type".into(), "font/woff2".into()]];
    assert!(storable(200, &font));
    let html = vec![vec!["content-type".into(), "text/html".into()]];
    assert!(!storable(200, &html), "text/html 200 是错误页不收");
    assert!(!storable(404, &js_hdrs()), "非 200 不收");
}

#[tokio::test]
async fn delivery_stream_marks_success_when_drained_and_failure_on_drop() {
    use futures_util::StreamExt;
    let (tx, rx) = mpsc::channel::<Bytes>(2);
    let (done_tx, done_rx) = oneshot::channel::<bool>();
    let mut stream = DeliveryStream::new(rx, done_tx);
    tx.send(Bytes::from_static(b"abc")).await.unwrap();
    drop(tx);
    let frame = stream.next().await.unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap(), &b"abc"[..]);
    assert!(stream.next().await.is_none());
    drop(stream);
    assert!(done_rx.await.unwrap(), "流被取完应标记成功");

    let (_tx2, rx2) = mpsc::channel::<Bytes>(1);
    let (done_tx2, done_rx2) = oneshot::channel::<bool>();
    drop(DeliveryStream::new(rx2, done_tx2));
    assert!(!done_rx2.await.unwrap(), "流提前被丢掉应标记失败");
}

#[tokio::test]
async fn hit_deletes_file_only_after_full_delivery() {
    let dir = temp_dir("hit");
    let url = "https://github.githubassets.com/hit.js";
    let body = Bytes::from(vec![b'x'; 100 * 1024]);
    save_in(&dir, url, &js_hdrs(), &body).unwrap();
    let cached = lookup_in(&dir, url).unwrap();
    let resp = serve_hit(cached, dir.clone(), url.to_string());
    let out = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(out, body);
    let file = dir.join(hash_name(url));
    let mut gone = false;
    for _ in 0..100 {
        if !file.exists() {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(gone, "完整交付后应删除缓存文件");

    // 交付中被丢弃时缓存文件必须保留。
    save_in(&dir, url, &js_hdrs(), &body).unwrap();
    let cached = lookup_in(&dir, url).unwrap();
    let resp = serve_hit(cached, dir.clone(), url.to_string());
    drop(resp);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(file.exists(), "未完整交付不得删除缓存文件");
    let _ = std::fs::remove_dir_all(&dir);
}

fn no_log() -> LogFn {
    Arc::new(|_: &str| {})
}

fn inflight_has(url: &str) -> bool {
    lock(&*INFLIGHT.get_or_init(|| Mutex::new(HashMap::new())))
        .contains_key(url)
}

#[tokio::test]
async fn shared_pull_coalesces_same_url_and_separates_different_urls() {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let url = format!("https://example.test/shared-{n}.js");
    let other = format!("https://example.test/other-{n}.js");
    let (e1, tx1) = join_or_start(&url);
    let (e2, tx2) = join_or_start(&url);
    let (e3, tx3) = join_or_start(&other);
    assert!(tx1.is_some(), "首个请求应发起拉取");
    assert!(tx2.is_none(), "第二个同 URL 请求不应再发起拉取");
    assert!(tx3.is_some(), "不同 URL 应各自发起拉取");
    assert!(Arc::ptr_eq(&e1, &e2));
    assert!(!Arc::ptr_eq(&e1, &e3));
    assert_eq!(e1.waiters.load(Ordering::SeqCst), 2);

    let asset = (200, js_hdrs(), Bytes::from_static(b"shared-body"));
    let rx1 = e1.rx.clone();
    let rx2 = e2.rx.clone();
    complete_pull(&url, &e1, tx1.unwrap(), Ok(asset.clone()), &no_log());
    let got1 = wait_result(rx1).await.unwrap();
    let got2 = wait_result(rx2).await.unwrap();
    assert_eq!(got1.2, got2.2);
    assert_eq!(got1.2.as_ptr(), got2.2.as_ptr(), "等待者应共享同一份正文内存");

    let mut w1 = Waiter::new(url.clone(), e1.clone(), no_log());
    w1.set_asset(&asset);
    w1.finish(true);
    let mut w2 = Waiter::new(url.clone(), e2.clone(), no_log());
    w2.set_asset(&asset);
    w2.finish(true);
    assert!(!inflight_has(&url), "所有等待者结束后应清理共享条目");

    complete_pull(&other, &e3, tx3.unwrap(), Err("失败".to_string()), &no_log());
    assert!(!inflight_has(&other));
}

#[tokio::test]
async fn shared_pull_all_waiters_abort_keeps_entry_until_complete_then_cleans() {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let url = format!("https://example.test/abort-{n}.js");
    let (entry, tx) = join_or_start(&url);
    let waiter = Waiter::new(url.clone(), entry.clone(), no_log());
    drop(waiter);
    assert!(entry.failed.load(Ordering::SeqCst));
    assert_eq!(entry.waiters.load(Ordering::SeqCst), 0);
    assert!(inflight_has(&url), "拉取未完成时条目必须保留给后来请求");

    let asset = (200, js_hdrs(), Bytes::from_static(b"full-body"));
    complete_pull(&url, &entry, tx.unwrap(), Ok(asset), &no_log());
    assert!(!inflight_has(&url), "拉取完成后无人等待应移除条目");
}

#[tokio::test]
async fn shared_pull_failure_notifies_waiters_and_allows_retry() {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let url = format!("https://example.test/fail-{n}.js");
    let (entry, tx) = join_or_start(&url);
    let rx1 = entry.rx.clone();
    let (entry2, tx2) = join_or_start(&url);
    assert!(tx2.is_none());
    let rx2 = entry2.rx.clone();
    complete_pull(&url, &entry, tx.unwrap(), Err("boom".to_string()), &no_log());
    assert_eq!(wait_result(rx1).await.unwrap_err(), "boom");
    assert_eq!(wait_result(rx2).await.unwrap_err(), "boom");
    assert!(!inflight_has(&url), "失败条目应立即移除");

    let (retry, retry_tx) = join_or_start(&url);
    assert!(retry_tx.is_some(), "失败后新请求应能重新拉取");
    assert!(!Arc::ptr_eq(&entry, &retry));
    complete_pull(&url, &retry, retry_tx.unwrap(), Err("stop".to_string()), &no_log());
}

#[tokio::test]
async fn shared_pull_one_success_one_abort_cleans_after_both_finish() {
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let url = format!("https://example.test/mixed-{n}.js");
    let (entry, tx) = join_or_start(&url);
    let (_, tx2) = join_or_start(&url);
    assert!(tx2.is_none());
    let rx = entry.rx.clone();
    let asset = (200, js_hdrs(), Bytes::from_static(b"mixed-body"));
    complete_pull(&url, &entry, tx.unwrap(), Ok(asset.clone()), &no_log());
    assert_eq!(wait_result(rx).await.unwrap().2, asset.2);

    let mut w1 = Waiter::new(url.clone(), entry.clone(), no_log());
    w1.set_asset(&asset);
    w1.finish(true);
    assert!(inflight_has(&url), "还有请求未结束时应保留条目");
    let mut w2 = Waiter::new(url.clone(), entry.clone(), no_log());
    w2.set_asset(&asset);
    w2.finish(false);
    assert!(entry.failed.load(Ordering::SeqCst));
    assert_eq!(entry.waiters.load(Ordering::SeqCst), 0);
    assert!(!inflight_has(&url));
}

#[test]
fn shared_pull_persists_full_body_only_once() {
    let dir = temp_dir("once");
    let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let url = format!("https://example.test/persist-{n}.js");
    let (_tx, rx) = watch::channel::<PullState>(None);
    let entry = Arc::new(SharedFetch {
        rx,
        waiters: AtomicUsize::new(0),
        failed: AtomicBool::new(false),
        persisted: AtomicBool::new(false),
    });
    let body = Bytes::from(vec![b'x'; 50000]);
    let asset = (200, js_hdrs(), body.clone());
    persist_once_in(&dir, &url, &entry, &asset, &no_log());
    let path = dir.join(hash_name(&url));
    let first = std::fs::read(&path).unwrap();
    assert_eq!(load_entry(&path).unwrap().body, body);

    let second = (200, js_hdrs(), Bytes::from_static(b"must-not-overwrite"));
    persist_once_in(&dir, &url, &entry, &second, &no_log());
    assert_eq!(std::fs::read(&path).unwrap(), first, "同一结果不得重复落盘覆盖");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn viewscreen_asset_headers_get_immutable_cache_control() {
    let out = with_immutable_cache(js_hdrs());
    let cc: Vec<&Vec<String>> = out
        .iter()
        .filter(|h| h[0].eq_ignore_ascii_case("cache-control"))
        .collect();
    assert_eq!(cc.len(), 1, "应恰好注入一条 cache-control");
    assert_eq!(cc[0][1], "public, max-age=31536000, immutable");
    assert!(out
        .iter()
        .any(|h| h[0] == "content-type" && h[1] == "application/javascript"));
}

#[test]
fn viewscreen_immutable_cache_control_replaces_upstream_ones() {
    let mut hdrs = js_hdrs();
    hdrs.push(vec!["Cache-Control".to_string(), "no-store".to_string()]);
    hdrs.push(vec!["cache-control".to_string(), "max-age=60".to_string()]);
    let out = with_immutable_cache(hdrs);
    let cc: Vec<&Vec<String>> = out
        .iter()
        .filter(|h| h[0].eq_ignore_ascii_case("cache-control"))
        .collect();
    assert_eq!(cc.len(), 1, "上游自带的 cache-control 应被替换，只剩我们一条");
    assert_eq!(cc[0][1], "public, max-age=31536000, immutable");
}
