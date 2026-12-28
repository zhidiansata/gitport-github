/// 段数为剩余字节除以 128KB 向上取整。
#[test]
fn strand_count_formula() {
    use super::{strand_count, SEGMENT_BYTES};
    // 1KB 开 1 段。
    assert_eq!(strand_count(1024), 1);
    // 128KB 开 1 段。
    assert_eq!(strand_count(SEGMENT_BYTES), 1);
    // 128KB+1B 开 2 段。
    assert_eq!(strand_count(SEGMENT_BYTES + 1), 2);
    // 900KB 开 8 段。
    assert_eq!(strand_count(900 * 1024), 8);
    // 6.875MB 开 55 段。
    assert_eq!(strand_count(7 * 1024 * 1024 - SEGMENT_BYTES), 55);
    // 63.875MB 开 511 段，无上限。
    assert_eq!(strand_count(64 * 1024 * 1024 - SEGMENT_BYTES), 511);
}

/// h1 请求应改写为 origin-form 并补 Host。
#[test]
fn h1_origin_form_rewrites_uri_and_host() {
    use crate::server::upstream::h1_origin_form;
    use crate::server::upstream::empty_body;
    let build = |uri: &str| {
        hyper::Request::builder()
            .uri(uri)
            .header("accept", "*/*")
            .body(empty_body())
            .unwrap()
    };
    let req = h1_origin_form(build(
        "https://viewscreen.githubusercontent.com/markdown/mermaid?docs_host=https%3A%2F%2Fdocs.github.com&color_mode=light",
    ))
    .unwrap();
    assert_eq!(
        req.uri(),
        "/markdown/mermaid?docs_host=https%3A%2F%2Fdocs.github.com&color_mode=light",
        "请求行必须 origin-form"
    );
    assert_eq!(
        req.headers().get("host").unwrap(),
        "viewscreen.githubusercontent.com",
        "必须显式带 Host 头"
    );
    assert_eq!(req.headers().get("accept").unwrap(), "*/*", "原头不丢");
    // 缺 authority 直接失败。
    assert!(h1_origin_form(build("/no/authority")).is_err());
}
