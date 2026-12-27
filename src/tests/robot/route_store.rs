//! routes.json 容错解析与节点构造钉子：坏段不拖垮好段、重复/空域名标 salvaged、intentTable 固定键序且不因坏行触发回写、节点 IP/hosts/ECH 规范化与拒绝条件。

use super::*;
use crate::robot::route::{IpSpec, IpNode};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

fn capture() -> (LogFn, Arc<Mutex<Vec<String>>>) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let log: LogFn = Arc::new(move |s: &str| sink.lock().unwrap().push(s.to_string()));
    (log, lines)
}

fn spec(ip: &str, hosts: &[&str], latency: Option<u64>, ech: Option<&str>) -> IpSpec {
    IpSpec {
        ip: ip.to_string(),
        hosts: hosts.iter().map(|s| s.to_string()).collect(),
        latency,
        ech: ech.map(str::to_string),
    }
}

#[test]
fn parse_rejects_non_json_and_non_object() {
    assert!(parse_routes_tolerant("not json", None).is_none());
    assert!(parse_routes_tolerant("[]", None).is_none());
    assert!(parse_routes_tolerant("null", None).is_none());
}

/// 缺段是合法默认值且不算 salvaged（启动时不该因此回写磁盘）。
#[test]
fn parse_missing_sections_is_clean_default() {
    let (doc, salvaged) = parse_routes_tolerant("{}", None).expect("空对象应可解析");
    assert!(!salvaged);
    assert!(doc.ips.is_empty());
    assert!(doc.content.is_empty());
    assert!(doc.intent_table.is_empty());
}

/// ips 段类型错：只丢该段并标 salvaged；routes.content 正常段仍保留。
#[test]
fn parse_bad_ips_section_salvages_but_keeps_content() {
    let (log, lines) = capture();
    let raw = r#"{
        "ips": [{"ip": "1.1.1.1", "hosts": ["a.example"]}, {"ip": 123}],
        "routes": {"content": ["githubassets.com"]}
    }"#;
    let (doc, salvaged) = parse_routes_tolerant(raw, Some(&log)).expect("对象应可解析");
    assert!(salvaged, "ips 段坏应标 salvaged");
    assert!(doc.ips.is_empty(), "整段 ips 丢弃");
    assert_eq!(doc.content, vec!["githubassets.com".to_string()]);
    let got = lines.lock().unwrap();
    assert!(got.iter().any(|l| l.contains("routes.json ips 段写坏")), "实际: {got:?}");
}

/// content 名单：trim 后去重、空/非字符串丢弃并标 salvaged；停读的旧 routes 段只记日志不标 salvaged。
#[test]
fn parse_content_dedupes_and_drops_bad_rows() {
    let (log, lines) = capture();
    let raw = r#"{
        "routes": {
            "content": [" githubassets.com ", "githubassets.com", "", "   ", 7, "codeload.github.com"],
            "legacy": [{"host": "x"}]
        }
    }"#;
    let (doc, salvaged) = parse_routes_tolerant(raw, Some(&log)).expect("对象应可解析");
    assert!(salvaged, "重复/空行应标 salvaged");
    assert_eq!(
        doc.content,
        vec!["githubassets.com".to_string(), "codeload.github.com".to_string()]
    );
    let got = lines.lock().unwrap();
    assert!(got.iter().any(|l| l.contains("重复域名 githubassets.com")), "实际: {got:?}");
    assert!(got.iter().any(|l| l.contains("有空域名")), "实际: {got:?}");
    assert!(got.iter().any(|l| l.contains("routes[legacy] 段已停读")), "实际: {got:?}");
}

/// content 非数组：标 salvaged 并丢弃该段。
#[test]
fn parse_content_wrong_type_salvages() {
    let (log, lines) = capture();
    let (doc, salvaged) =
        parse_routes_tolerant(r#"{"routes": {"content": "githubassets.com"}}"#, Some(&log))
            .expect("对象应可解析");
    assert!(salvaged);
    assert!(doc.content.is_empty());
    assert!(lines.lock().unwrap().iter().any(|l| l.contains("routes[content] 格式不对")));
}

/// intentTable：serde_json 键序无序，输出必须固定 intercept → download → cache → shard；模式 trim 并去掉空/非字符串；非法行/空数组丢弃但不标 salvaged（绝不能触发写盘改手改表）。
#[test]
fn parse_intent_table_orders_keys_and_ignores_invalid_rows_without_salvage() {
    let (log, lines) = capture();
    let raw = r#"{
        "intentTable": {
            "shard": [" *.shard.test "],
            "bogus": ["*.bogus.test"],
            "cache": ["*.cache.test", "", 42],
            "download": [],
            "intercept": ["*.intercept.test", "  *.second.test  "]
        }
    }"#;
    let (doc, salvaged) = parse_routes_tolerant(raw, Some(&log)).expect("对象应可解析");
    assert!(!salvaged, "intentTable 坏行不该标 salvaged（避免回写手改表）");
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
    let logs = lines.lock().unwrap();
    assert!(logs.iter().any(|l| l.contains("intentTable] 非法行丢弃")), "实际: {logs:?}");
}

/// intentTable 整段不是对象：空表直连、不标 salvaged，并有日志。
#[test]
fn parse_intent_table_non_object_is_empty_without_salvage() {
    let (log, lines) = capture();
    let (doc, salvaged) =
        parse_routes_tolerant(r#"{"intentTable": ["intercept"]}"#, Some(&log))
            .expect("对象应可解析");
    assert!(!salvaged);
    assert!(doc.intent_table.is_empty());
    let got = lines.lock().unwrap();
    assert!(got.iter().any(|l| l.contains("intentTable] 段写坏")), "实际: {got:?}");
}

/// 节点构造：ip/hosts/ech 规范化（trim、去尾点、小写、丢空 hosts、相邻重复合并），latency 保留。
#[test]
fn build_node_normalizes_fields() {
    let node: IpNode = build_node(spec(
        " 1.1.1.1 ",
        &["  GitHubAssets.com. ", "", "   ", "githubassets.com", "API.GitHub.com."],
        Some(42),
        Some("  ECH.Example.com. "),
    ))
    .expect("合法节点应构造成功");
    assert_eq!(node.raw, "1.1.1.1");
    assert_eq!(node.ip, "1.1.1.1");
    assert_eq!(node.hosts, vec!["githubassets.com", "api.github.com"]);
    assert_eq!(node.latency.load(Ordering::Relaxed), 42);
    assert_eq!(node.ech.as_deref(), Some("ech.example.com"));
}

#[test]
fn build_node_defaults_latency_and_blank_ech() {
    let node = build_node(spec("8.8.8.8", &["x.example"], None, Some(" ... "))).unwrap();
    assert_eq!(node.latency.load(Ordering::Relaxed), 0);
    assert_eq!(node.ech, None, "只有空白/点的 ECH 应视为未配置");
}

/// 拒绝条件：非单个点分 IPv4、空 IP；hosts 全空；错误信息带原因便于日志定位。
#[test]
fn build_node_rejects_bad_specs() {
    for bad_ip in ["", "1.2.3.4,5.6.7.8", "1.2.3.4/24", "256.1.1.1", "localhost"] {
        let err = build_node(spec(bad_ip, &["a.example"], None, None))
            .expect_err(&format!("ip={bad_ip:?} 应拒绝"));
        assert!(err.contains("单个点分地址"), "ip={bad_ip:?} 实际: {err}");
    }
    let err = build_node(spec("1.1.1.1", &["", "  "], None, None))
        .expect_err("hosts 全空应拒绝");
    assert!(err.contains("hosts 为空"), "实际: {err}");
}