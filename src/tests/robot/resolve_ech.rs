//! DoH 应答与 ECH 公钥解析测试。

use super::{ech_from_json, ech_from_record};

/// 标准 type65 记录样例。
#[test]
fn parses_ech_from_https_answer() {
    let body = r#"{"Status":0,"TC":false,"RD":true,"RA":true,"AD":false,"CD":false,
        "Question":[{"name":"cloudflare-ech.com","type":65}],
        "Answer":[{"name":"cloudflare-ech.com","type":65,"TTL":300,
        "data":"1 . alpn=\"h3,h2\" ipv4hint=104.16.249.129 ech=Zm9vYmFy"}]}"#;
    let cfg = ech_from_json(body).expect("应解析出公钥");
    assert_eq!(cfg, b"foobar");
}

/// 多条 Answer 中跳过非 65 记录。
#[test]
fn picks_type65_among_answers() {
    let body = r#"{"Status":0,
        "Answer":[
            {"name":"x.com","type":1,"TTL":60,"data":"104.16.249.129"},
            {"name":"x.com","type":65,"TTL":300,"data":"1 . alpn=h2 ech=Zm9vYg=="},
            {"name":"x.com","type":28,"TTL":60,"data":"2606:4700::1111"}
        ]}"#;
    let cfg = ech_from_json(body).expect("应从第二条拿到");
    assert_eq!(cfg, b"foob");
}

/// 缺 ech、NODATA 或非零 Status 均明确报错。
#[test]
fn errors_are_speakable() {
    let no_ech = r#"{"Status":0,"Answer":[{"name":"x.com","type":65,"TTL":300,"data":"1 . alpn=h2"}]}"#;
    assert!(ech_from_json(no_ech).unwrap_err().contains("ech 参数"));
    let nodata = r#"{"Status":0}"#;
    assert!(ech_from_json(nodata).unwrap_err().contains("Answer"));
    let servfail = r#"{"Status":2}"#;
    assert!(ech_from_json(servfail).unwrap_err().contains("Status"));
    assert!(ech_from_json("不是JSON").unwrap_err().contains("JSON"));
}

/// 单条记录解析支持引号与裸 token，空参数报错。
#[test]
fn record_level_extraction() {
    assert_eq!(
        ech_from_record("1 . alpn=h2 ech=Zm9vYmFy").unwrap().unwrap(),
        b"foobar"
    );
    assert_eq!(
        ech_from_record("1 . ech=\"Zm9vYg==\" ipv4hint=1.2.3.4")
            .unwrap()
            .unwrap(),
        b"foob"
    );
    assert!(ech_from_record("1 . alpn=h2").unwrap().is_none());
    assert!(ech_from_record("1 . ech=").is_err());
    assert!(ech_from_record("1 . ech=@@@").is_err());
}

