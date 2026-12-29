use super::{assemble, strand_count, SEGMENT_BYTES};

/// 段数为剩余字节除以 128KB 向上取整。
#[test]
fn strand_count_formula() {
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

/// 乱序分片应按起点重排拼接。
#[test]
fn assemble_orders_and_joins() {
    let segs = vec![
        (4u64, b"BBB".to_vec()),
        (0u64, b"AAAA".to_vec()),
        (7u64, b"CC".to_vec()),
    ];
    let out = assemble(segs, 9).expect("乱序应可拼装");
    assert_eq!(out, b"AAAABBBCC");
}

/// 单段即全文件。
#[test]
fn assemble_single_segment() {
    let out = assemble(vec![(0, b"hello".to_vec())], 5).expect("单段应通过");
    assert_eq!(out, b"hello");
}

/// 缺口感分片拒绝。
#[test]
fn assemble_rejects_gap() {
    let segs = vec![(0u64, b"AA".to_vec()), (5u64, b"BB".to_vec())];
    let err = assemble(segs, 7).expect_err("缺口必须拒绝");
    assert!(err.contains("不连续"), "错误应说明不连续: {err}");
}

/// 重叠分片拒绝。
#[test]
fn assemble_rejects_overlap() {
    let segs = vec![(0u64, b"AAA".to_vec()), (2u64, b"BB".to_vec())];
    let err = assemble(segs, 5).expect_err("重叠必须拒绝");
    assert!(err.contains("不连续"), "错误应说明不连续: {err}");
}

/// 总长不符拒绝。
#[test]
fn assemble_rejects_total_mismatch() {
    let segs = vec![(0u64, b"AA".to_vec())];
    let err = assemble(segs, 3).expect_err("总长不符必须拒绝");
    assert!(err.contains("总长"), "错误应说明总长: {err}");
}

/// 空文件允许且产物为空。
#[test]
fn assemble_empty_file() {
    let out = assemble(Vec::new(), 0).expect("空文件应通过");
    assert!(out.is_empty());
}
