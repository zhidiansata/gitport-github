//! routes.json 解析与装载测试。

use super::*;
use crate::robot::route::{IpNode, IpSpec};
use std::sync::atomic::Ordering;

fn spec(ip: &str, hosts: &[&str], latency: Option<u64>, ech: Option<&str>) -> IpSpec {
    IpSpec {
        ip: ip.to_string(),
        hosts: hosts.iter().map(|s| s.to_string()).collect(),
        latency,
        ech: ech.map(str::to_string),
    }
}

fn parse_ok(raw: &str) -> TopoDoc {
    let parsed = parse_routes(raw);
    assert!(parsed.errors.is_empty(), "应解析成功: {:?}", parsed.errors);
    parsed.doc
}

fn parse_errors(raw: &str) -> Vec<String> {
    let parsed = parse_routes(raw);
    assert!(!parsed.errors.is_empty(), "{raw:?} 应解析出错误");
    parsed.errors
}

#[test]
fn parse_rejects_non_json_and_non_object() {
    for raw in ["not json", "[]", "null"] {
        assert!(!parse_errors(raw).is_empty(), "{raw:?} 应解析失败");
    }
    assert!(parse_errors("not json")
        .iter()
        .any(|e| e.contains("不是合法 JSON")));
    for raw in ["[]", "null"] {
        assert!(parse_errors(raw)
            .iter()
            .any(|e| e.contains("根必须是 JSON 对象")));
    }
}

/// 缺省分区取空；类型错误拒绝。
#[test]
fn parse_accepts_missing_and_empty_ips() {
    assert!(parse_ok("{}").ips.is_empty());
    assert!(parse_ok(r#"{"ips":[]}"#).ips.is_empty());
    assert!(parse_errors(r#"{"ips":"oops"}"#)
        .iter()
        .any(|e| e.contains("字段类型不合法")));

    let doc = parse_ok(r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"]}]}"#);
    assert_eq!(doc.ips.len(), 1);
    assert!(doc.content.is_empty());
    assert!(doc.intent_table.is_empty());
}

/// 只拒绝类型错误；坏 IP、大小写、重复域名等语义值原样装载。
#[test]
fn parse_rejects_types_and_loads_bad_values() {
    for raw in [
        r#"{"ips":[{"ip":123}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":"github.com"}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"latency":"100"}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"ech":123}]}"#,
    ] {
        assert!(
            parse_errors(raw)
                .iter()
                .any(|e| e.contains("字段类型不合法")),
            "类型错应拒绝: {raw}"
        );
    }
    for raw in [
        r#"{"ips":[{"ip":"999.1.1.1","hosts":["github.com"]}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["GitHub.com"]}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com."]}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":[" github.com"]}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com","github.com"]}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":[]}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"ech":null}]}"#,
        r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"ech":"ECH.Example.com"}]}"#,
    ] {
        let doc = parse_ok(raw);
        assert_eq!(doc.ips.len(), 1, "语义坏值应原样装载: {raw}");
    }
}

/// content 只验类型；未知键忽略，语义坏值原样装载。
#[test]
fn parse_content_types_only_and_ignores_unknown_keys() {
    let base_ips = r#""ips":[{"ip":"1.1.1.1","hosts":["github.com"]}]"#;
    for rest in [
        r#""routes":"oops""#,
        r#""routes":{"content":"githubassets.com"}"#,
        r#""routes":{"content":["githubassets.com",7]}"#,
    ] {
        let raw = format!("{{{base_ips},{rest}}}");
        let errs = parse_errors(&raw);
        assert!(
            errs.iter().any(|e| e.contains("字段类型不合法")),
            "raw={raw} 实际错误: {errs:?}"
        );
    }
    for (rest, want_len) in [
        (r#""routes":{"content":["githubassets.com","githubassets.com"]}"#, 2),
        (r#""routes":{"content":[" githubassets.com "]}"#, 1),
        (r#""routes":{"content":["GitHubAssets.com"]}"#, 1),
    ] {
        let raw = format!("{{{base_ips},{rest}}}");
        assert_eq!(
            parse_ok(&raw).content.len(),
            want_len,
            "坏值应原样装载: {raw}"
        );
    }

    let raw = format!(
        r#"{{{base_ips},"routes":{{"content":["codeload.github.com"],"legacy":[{{"host":"x"}}]}}}}"#
    );
    let doc = parse_ok(&raw);
    assert_eq!(doc.content, vec!["codeload.github.com".to_string()]);
}

/// intentTable 按固定四键顺序装载，未知去向名忽略，空数组保留。
#[test]
fn parse_intent_table_ordered_and_types_only() {
    let raw = r#"{
        "ips": [{"ip": "1.1.1.1", "hosts": ["github.com"]}],
        "intentTable": {
            "shard": ["*.shard.test"],
            "cache": ["*.cache.test"],
            "intercept": ["*.intercept.test", "*.second.test"],
            "bogus": ["x.com"]
        }
    }"#;
    let doc = parse_ok(raw);
    let got: Vec<(&str, Vec<&str>)> = doc
        .intent_table
        .iter()
        .map(|r| (r.intent.as_str(), r.patterns.iter().map(String::as_str).collect()))
        .collect();
    assert_eq!(
        got,
        vec![
            ("intercept", vec!["*.intercept.test", "*.second.test"]),
            ("cache", vec!["*.cache.test"]),
            ("shard", vec!["*.shard.test"]),
        ]
    );

    for section in [
        r#""intentTable": ["intercept"]"#,
        r#""intentTable": {"cache": ["*.cache.test", 42]}"#,
    ] {
        let raw = format!(
            r#"{{"ips":[{{"ip":"1.1.1.1","hosts":["github.com"]}}],{section}}}"#
        );
        let errs = parse_errors(&raw);
        assert!(
            errs.iter().any(|e| e.contains("字段类型不合法")),
            "section={section} 实际错误: {errs:?}"
        );
    }

    let raw = r#"{
        "ips": [{"ip": "1.1.1.1", "hosts": ["github.com"]}],
        "intentTable": {"download": [], "intercept": [" *.x.test "]}
    }"#;
    let doc = parse_ok(raw);
    assert_eq!(doc.intent_table.len(), 2);
    assert_eq!(doc.intent_table[0].intent, "intercept");
    assert_eq!(doc.intent_table[0].patterns, vec![" *.x.test ".to_string()]);
    assert_eq!(doc.intent_table[1].intent, "download");
    assert!(doc.intent_table[1].patterns.is_empty());
}

/// 节点转换不修改字段，latency 缺省 0。
#[test]
fn build_node_keeps_fields_verbatim() {
    let node: IpNode = build_node(spec(
        "1.1.1.1",
        &["githubassets.com", "*.github.com(api,docs)"],
        Some(42),
        Some("cloudflare-ech.com"),
    ));
    assert_eq!(node.ip, "1.1.1.1");
    assert_eq!(node.hosts, vec!["githubassets.com", "*.github.com(api,docs)"]);
    assert_eq!(node.latency.load(Ordering::Relaxed), 42);
    assert_eq!(node.ech.as_deref(), Some("cloudflare-ech.com"));

    let node = build_node(spec("8.8.8.8", &["x.example"], None, None));
    assert_eq!(node.latency.load(Ordering::Relaxed), 0);
    assert_eq!(node.ech, None);
}

/// 非法语义值不修正，原样进入内存节点。
#[test]
fn build_node_keeps_bad_values_verbatim() {
    for bad_ip in ["", " 1.1.1.1", "1.2.3.4,5.6.7.8", "1.2.3.4/24", "256.1.1.1", "localhost"] {
        let node = build_node(spec(bad_ip, &["a.example"], None, None));
        assert_eq!(node.ip, bad_ip);
    }
    let node = build_node(spec("1.1.1.1", &["API.GitHub.com", "API.GitHub.com"], None, None));
    assert_eq!(node.hosts, vec!["API.GitHub.com", "API.GitHub.com"]);
}

/// 坏值照常装载且不写盘；缺文件或类型错误拒绝装载。
#[test]
fn serial_load_loads_bad_values_and_rejects_bad_shape() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_strict_routes_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("routes.json");

    let bad_value = r#"{
  "ips": [
    {"ip": "1.2.3.4", "hosts": ["github.com"]},
    {"ip": "999.9.9.9", "hosts": ["github.com"]}
  ]
}"#;
    std::fs::write(&path, bad_value).unwrap();
    crate::robot::route::install_test(Vec::new(), Vec::new());
    serial_load(&dir, Vec::new(), None).unwrap();
    let ips: Vec<String> = crate::robot::route::dial_targets("github.com")
        .unwrap()
        .into_iter()
        .map(|t| t.ip)
        .collect();
    assert_eq!(ips, vec!["1.2.3.4".to_string(), "999.9.9.9".to_string()]);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), bad_value, "启动读取不改文件");
    assert!(!dir.join("routes.json.bak").exists(), "不得生成备份");

    // 文件不存在拒绝。
    let _ = std::fs::remove_file(&path);
    let err = serial_load(&dir, Vec::new(), None).unwrap_err();
    assert!(err.contains("文件不存在"), "{err}");
    assert!(!path.exists(), "失败不得写出文件");

    // 类型错误整份拒绝，不装载。
    let bad_shape = r#"{"ips":[{"ip":"9.9.9.9","hosts":"github.com"}]}"#;
    std::fs::write(&path, bad_shape).unwrap();
    crate::robot::route::install_test(Vec::new(), Vec::new());
    let err = serial_load(&dir, Vec::new(), None).unwrap_err();
    assert!(err.contains("字段类型不合法"), "{err}");
    assert!(crate::robot::route::route_for("github.com").is_none(), "类型错不得装载");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), bad_shape);

    // 合法文件原样装载。
    let ok = r#"{"ips":[{"ip":"9.9.9.9","hosts":["github.com"]}]}"#;
    std::fs::write(&path, ok).unwrap();
    serial_load(&dir, Vec::new(), None).unwrap();
    assert_eq!(
        crate::robot::route::dial_targets("github.com")
            .unwrap()
            .into_iter()
            .map(|t| t.ip)
            .collect::<Vec<_>>(),
        vec!["9.9.9.9".to_string()]
    );

    // 装回种子表清场。
    crate::robot::route_store::install_seed_routes();
    let _ = std::fs::remove_dir_all(&dir);
}

/// 合法文件原样装载且不写盘。
#[test]
fn serial_load_valid_file_leaves_disk_untouched() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_strict_routes_ok_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let raw = r#"{
  "ips": [{"ip": "9.9.9.9", "hosts": ["github.com", "*.githubusercontent.com"]}],
  "routes": {"content": ["*.githubusercontent.com"]}
}"#;
    let path = dir.join("routes.json");
    std::fs::write(&path, raw).unwrap();
    serial_load(&dir, Vec::new(), None).unwrap();
    let targets: Vec<String> = crate::robot::route::dial_targets("github.com")
        .unwrap()
        .into_iter()
        .map(|t| t.ip)
        .collect();
    assert_eq!(targets, vec!["9.9.9.9".to_string()]);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), raw, "健康启动零写盘");
    assert!(!dir.join("routes.json.bak").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// 任一区块类型错整份拒绝。
#[test]
fn serial_load_bad_shape_rejects_whole_file() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_sections_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("routes.json");

    let raw = r#"{
      "ips": [{"ip": "9.9.9.9", "hosts": ["github.com"]}],
      "routes": {"content": "oops"},
      "intentTable": {"bogus": ["x.com"]}
    }"#;
    std::fs::write(&path, raw).unwrap();
    crate::robot::route::install_test(Vec::new(), Vec::new());
    let err = serial_load(&dir, Vec::new(), None).unwrap_err();
    assert!(err.contains("字段类型不合法"), "{err}");
    assert!(
        crate::robot::route::route_for("github.com").is_none(),
        "有坏分区的表不得装载"
    );

    crate::robot::route_store::install_seed_routes();
    let _ = std::fs::remove_dir_all(&dir);
}