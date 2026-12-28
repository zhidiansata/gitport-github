//! 下载通道纯函数钉子：Location 解析、Content-Disposition 文件名、状态/响应头判定。

use super::*;

#[test]
fn resolve_location_shapes() {
    // 绝对地址原样。
    assert_eq!(
        resolve_location("https://a.example/x/f", "https://b.example/y"),
        "https://b.example/y"
    );
    // /开头：host 直拼。
    assert_eq!(
        resolve_location("https://a.example/x/f", "/y"),
        "https://a.example/y"
    );
    // 无斜杠相对：子路径目录必须补回 "/"。
    assert_eq!(
        resolve_location("https://a.example/x/f", "g"),
        "https://a.example/x/g"
    );
    // 根路径文件下的相对：目录为空不出双斜杠。
    assert_eq!(
        resolve_location("https://a.example/f", "g"),
        "https://a.example/g"
    );
    // //协议相对：继承当前 scheme。
    assert_eq!(
        resolve_location("https://a.example/x", "//cdn.b.example/y"),
        "https://cdn.b.example/y"
    );
    // 多层子路径：只回到当前文件所在目录，不能丢掉中间目录。
    assert_eq!(
        resolve_location("https://a.example/x/y/z/f", "g"),
        "https://a.example/x/y/z/g"
    );
    // http 协议与协议相对同时继承。
    assert_eq!(
        resolve_location("http://a.example/x", "//cdn.b.example/y"),
        "http://cdn.b.example/y"
    );
    assert_eq!(
        resolve_location("http://a.example:8080/x/f", "/img/a.png"),
        "http://a.example:8080/img/a.png"
    );
    // 查询参数/锚点相对跳转：保留原路径，旧查询被替换。
    assert_eq!(
        resolve_location("https://a.example/x/f?old=1#frag", "?token=2"),
        "https://a.example/x/f?token=2"
    );
    assert_eq!(
        resolve_location("https://a.example/x/f?old=1#frag", "#top"),
        "https://a.example/x/f?old=1#top"
    );
}

/// Content-Disposition 解析：filename* 优先、普通 filename 兼容大小写/引号、路径分隔符消毒。
#[test]
fn disposition_name_parsing() {
    assert_eq!(
        disposition_name("attachment; filename=\"report.pdf\""),
        "report.pdf"
    );
    assert_eq!(
        disposition_name("attachment; FILENAME=plain.txt"),
        "plain.txt"
    );
    assert_eq!(
        disposition_name(
            "attachment; filename*=UTF-8''%E4%B8%AD%E6%96%87%20a.txt; filename=\"fallback.txt\""
        ),
        "中文 a.txt"
    );
    assert_eq!(
        disposition_name("attachment; filename=\"../dir\\a:b.txt\""),
        ".._dir_a_b.txt"
    );
    assert_eq!(disposition_name("inline"), "");
    assert_eq!(disposition_name(""), "");
}

/// 响应状态/头判定：206 与 3xx 边界、缺头一律空串或 None。
#[test]
fn response_header_classification() {
    let parts = http::Response::builder()
        .status(206)
        .header("content-range", "bytes 0-9/10")
        .header("content-disposition", "attachment; filename=a.js")
        .header("location", "/next")
        .header("content-encoding", "gzip")
        .body(())
        .unwrap()
        .into_parts()
        .0;
    assert!(is_206(&parts));
    assert!(!is_redirect(&parts));
    assert_eq!(content_range(&parts), "bytes 0-9/10");
    assert_eq!(disposition(&parts), "attachment; filename=a.js");
    assert_eq!(location(&parts), Some("/next"));
    assert!(has_content_encoding(&parts));

    for (status, redirect, partial) in [
        (200, false, false),
        (301, true, false),
        (300, true, false),
        (399, true, false),
        (400, false, false),
        (206, false, true),
    ] {
        let p = http::Response::builder().status(status).body(()).unwrap().into_parts().0;
        assert_eq!(is_redirect(&p), redirect, "status={status} redirect");
        assert_eq!(is_206(&p), partial, "status={status} 206");
    }

    let empty = http::Response::builder().status(200).body(()).unwrap().into_parts().0;
    assert_eq!(content_range(&empty), "");
    assert_eq!(disposition(&empty), "");
    assert_eq!(location(&empty), None);
    assert!(!has_content_encoding(&empty));
}

/// 同源判断：scheme + 域名（忽略大小写）+ 端口（缺省按协议补 443/80），空串/畸形一律不同源。
#[test]
fn same_origin_shapes() {
    // 同协议同域名不同路径：同源。
    assert!(same_origin(
        "https://v6.gh-proxy.org/https://github.com/a/b",
        "https://v6.gh-proxy.org/https://release-assets.githubusercontent.com/x?y=1"
    ));
    // 缺省端口与显式默认端口等价。
    assert!(same_origin(
        "https://a.example/x",
        "https://a.example:443/y"
    ));
    // 域名/协议大小写忽略。
    assert!(same_origin("https://A.Example/x", "HTTPS://a.example/y"));
    // 同域名不同端口：不同源。
    assert!(!same_origin(
        "https://a.example:443/x",
        "https://a.example:8443/y"
    ));
    // 端口不同：不同源。
    assert!(!same_origin("https://a.example/x", "https://a.example:444/y"));
    // 协议不同：不同源。
    assert!(!same_origin("http://a.example/x", "https://a.example/y"));
    // 域名不同：不同源。
    assert!(!same_origin("https://a.example/x", "https://b.example/x"));
    // 空串或畸形地址：不同源。
    assert!(!same_origin("", "https://a.example/x"));
    assert!(!same_origin("https://a.example/x", ""));
    assert!(!same_origin("https://", "https://a.example/x"));
    assert!(!same_origin("a.example/x", "https://a.example/x"));
}