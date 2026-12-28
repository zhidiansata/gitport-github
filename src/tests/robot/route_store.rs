//! routes.json 解析与分段装载测试：坏 JSON 整份空表，合法对象下 ips/routes/intentTable 三段互不连坐。

use super::*;
use crate::robot::route::{IpNode, IpSpec};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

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

/// ips 缺失/非数组/空数组均拒绝；最小合法表可解析。
#[test]
fn parse_requires_non_empty_ips() {
    assert!(parse_errors("{}").iter().any(|e| e.contains("缺少 ips")));
    assert!(parse_errors(r#"{"ips":"oops"}"#)
        .iter()
        .any(|e| e.contains("ips 必须是数组")));
    assert!(parse_errors(r#"{"ips":[]}"#)
        .iter()
        .any(|e| e.contains("ips 不能为空数组")));

    let doc = parse_ok(r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"]}]}"#);
    assert_eq!(doc.ips.len(), 1);
    assert!(doc.content.is_empty());
    assert!(doc.intent_table.is_empty());
}

/// 节点逐项报错：带 ips[序号] 与具体原因。
#[test]
fn parse_rejects_bad_ips_with_position() {
    let cases: &[(&str, &str)] = &[
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["a.example"]},{"ip":123}]}"#, "ips[1]"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["a.example"]},{"ip":"999.1.1.1","hosts":["a.example"]}]}"#, "ips[1]"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["GitHub.com"]}]}"#, "必须全小写"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com."]}]}"#, "尾部"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":[" github.com"]}]}"#, "含空白"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com","github.com"]}]}"#, "重复域名"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":[]}]}"#, "hosts 为空"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"ech":null}]}"#, "ech 必须是字符串"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"ech":"ECH.Example.com"}]}"#, "ech"),
        (r#"{"ips":[{"ip":"1.1.1.1","hosts":["github.com"],"latency":"100"}]}"#, "ips[0]"),
    ];
    for (raw, want) in cases {
        let errs = parse_errors(raw);
        assert!(
            errs.iter().any(|e| e.contains(want)),
            "raw={raw} 实际错误: {errs:?}"
        );
    }
}

/// content 名单：非数组/非字符串/重复/不合规写法均报错；未知 routes 键忽略。
#[test]
fn parse_rejects_bad_content_and_ignores_unknown_routes_keys() {
    let base_ips = r#""ips":[{"ip":"1.1.1.1","hosts":["github.com"]}]"#;
    let bad = [
        (r#""routes":"oops""#, "routes 必须是对象"),
        (r#""routes":{"content":"githubassets.com"}"#, "routes.content 必须是字符串数组"),
        (r#""routes":{"content":["githubassets.com",7]}"#, "routes.content[1] 必须是字符串"),
        (r#""routes":{"content":["githubassets.com","githubassets.com"]}"#, "重复域名"),
        (r#""routes":{"content":[" githubassets.com "]}"#, "含空白"),
        (r#""routes":{"content":["GitHubAssets.com"]}"#, "必须全小写"),
    ];
    for (rest, want) in bad {
        let raw = format!("{{{base_ips},{rest}}}");
        let errs = parse_errors(&raw);
        assert!(
            errs.iter().any(|e| e.contains(want)),
            "raw={raw} 实际错误: {errs:?}"
        );
    }

    let raw = format!(
        r#"{{{base_ips},"routes":{{"content":["codeload.github.com"],"legacy":[{{"host":"x"}}]}}}}"#
    );
    let doc = parse_ok(&raw);
    assert_eq!(doc.content, vec!["codeload.github.com".to_string()]);
}

/// intentTable：合法行按固定四键顺序装表；未知去向/空数组/非字符串/带首尾空白均报错。
#[test]
fn parse_intent_table_strict_and_ordered() {
    let raw = r#"{
        "ips": [{"ip": "1.1.1.1", "hosts": ["github.com"]}],
        "intentTable": {
            "shard": ["*.shard.test"],
            "cache": ["*.cache.test"],
            "intercept": ["*.intercept.test", "*.second.test"]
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

    let bad: &[(&str, &str)] = &[
        (r#""intentTable": ["intercept"]"#, "intentTable 必须是对象"),
        (r#""intentTable": {"bogus": ["x.com"]}"#, "去向名"),
        (r#""intentTable": {"download": []}"#, "不能为空数组"),
        (r#""intentTable": {"cache": ["*.cache.test", 42]}"#, "必须是字符串"),
        (r#""intentTable": {"intercept": [" *.x.test "]}"#, "首尾空白"),
    ];
    for (section, want) in bad {
        let raw = format!(
            r#"{{"ips":[{{"ip":"1.1.1.1","hosts":["github.com"]}}],{section}}}"#
        );
        let errs = parse_errors(&raw);
        assert!(
            errs.iter().any(|e| e.contains(want)),
            "section={section} 实际错误: {errs:?}"
        );
    }
}

/// 节点构造：只校验不修改；合法原样保留，latency 缺省 0。
#[test]
fn build_node_keeps_fields_verbatim() {
    let node: IpNode = build_node(spec(
        "1.1.1.1",
        &["githubassets.com", "*.github.com(api,docs)"],
        Some(42),
        Some("cloudflare-ech.com"),
    ))
    .expect("合法节点应构造成功");
    assert_eq!(node.ip, "1.1.1.1");
    assert_eq!(node.hosts, vec!["githubassets.com", "*.github.com(api,docs)"]);
    assert_eq!(node.latency.load(Ordering::Relaxed), 42);
    assert_eq!(node.ech.as_deref(), Some("cloudflare-ech.com"));

    let node = build_node(spec("8.8.8.8", &["x.example"], None, None)).unwrap();
    assert_eq!(node.latency.load(Ordering::Relaxed), 0);
    assert_eq!(node.ech, None);
}

/// 拒绝条件：不再 trim/转小写/去尾点/去重；错误信息带原因便于日志定位。
#[test]
fn build_node_rejects_non_canonical_specs() {
    for bad_ip in ["", " 1.1.1.1", "1.2.3.4,5.6.7.8", "1.2.3.4/24", "256.1.1.1", "localhost"] {
        let err = build_node(spec(bad_ip, &["a.example"], None, None))
            .expect_err(&format!("ip={bad_ip:?} 应拒绝"));
        assert!(err.contains("单个点分地址"), "ip={bad_ip:?} 实际: {err}");
    }
    let cases: &[(&[&str], Option<&str>, &str)] = &[
        (&[], None, "hosts 为空"),
        (&["  "], None, "含空白"),
        (&["API.GitHub.com"], None, "必须全小写"),
        (&["github.com."], None, "尾部"),
        (&["github.com", "github.com"], None, "重复域名"),
        (&["github.com"], Some(" ... "), "ech"),
        (&["github.com"], Some("ECH.Example.com"), "ech"),
    ];
    for (hosts, ech, want) in cases {
        let err = build_node(spec("1.1.1.1", hosts, None, *ech))
            .expect_err(&format!("hosts={hosts:?} ech={ech:?} 应拒绝"));
        assert!(err.contains(want), "hosts={hosts:?} 实际: {err}");
    }
}

/// 坏节点：本次空路由但日志指出位置，启动不写盘；之后主动保存才覆盖内存表。
#[test]
fn serial_load_invalid_file_uses_good_sections_and_save_overwrites() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_strict_routes_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("routes.json");

    let bad = r#"{
  "ips": [
    {"ip": "1.2.3.4", "hosts": ["github.com"]},
    {"ip": "999.9.9.9", "hosts": ["github.com"]}
  ]
}"#;
    std::fs::write(&path, bad).unwrap();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let log: LogFn = Arc::new(move |s: &str| sink.lock().unwrap().push(s.to_string()));
    serial_load(&dir, Vec::new(), Some(log));

    assert!(crate::robot::route::route_for("github.com").is_none(), "坏 ips 段应空路由");
    {
        let got = lines.lock().unwrap();
        assert!(
            got.iter().any(|l| l.contains("ips[1]") && l.contains("单个点分地址")),
            "日志应指明位置与原因: {got:?}"
        );
    }
    assert_eq!(std::fs::read_to_string(&path).unwrap(), bad, "启动读取不改文件");
    assert!(!dir.join("routes.json.bak").exists(), "不得生成备份");

    save_routes_now();
    assert_ne!(std::fs::read_to_string(&path).unwrap(), bad, "主动保存应覆盖为内存表");
    assert!(!dir.join("routes.json.bak").exists());

    // 文件不存在：启动空表，主动保存照常写出。
    let _ = std::fs::remove_file(&path);
    serial_load(&dir, Vec::new(), None);
    assert!(crate::robot::route::route_for("github.com").is_none());
    save_routes_now();
    assert!(path.exists(), "主动保存应写出文件");

    // 清场：装回种子表。
    crate::robot::route_store::install_seed_routes();
    let ok = r#"{"ips":[{"ip":"9.9.9.9","hosts":["github.com"]}]}"#;
    std::fs::write(&path, ok).unwrap();
    serial_load(&dir, Vec::new(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

/// 合法文件：原样装载、启动零写盘、无 .bak。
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
    serial_load(&dir, Vec::new(), None);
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

/// 分区独立：坏 ips 不影响好 intentTable；坏 content/intentTable 不影响好 ips。
#[test]
fn serial_load_sections_isolated() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    use crate::server::mitm::intent::{intent_of, Intent};
    let dir = std::env::temp_dir().join(format!("gitport_sections_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("routes.json");

    let raw = r#"{
      "ips": [{"ip": "999.9.9.9", "hosts": ["github.com"]}],
      "intentTable": {"intercept": ["collector.github.com"]}
    }"#;
    std::fs::write(&path, raw).unwrap();
    serial_load(&dir, Vec::new(), None);
    assert!(crate::robot::route::route_for("github.com").is_none());
    assert_eq!(
        intent_of("collector.github.com", "/"),
        Some(Intent::Intercept),
        "坏 ips 不应连坐 intentTable"
    );

    let raw2 = r#"{
      "ips": [{"ip": "9.9.9.9", "hosts": ["github.com"]}],
      "routes": {"content": "oops"},
      "intentTable": {"bogus": ["x.com"]}
    }"#;
    std::fs::write(&path, raw2).unwrap();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let log: LogFn = Arc::new(move |s: &str| sink.lock().unwrap().push(s.to_string()));
    serial_load(&dir, Vec::new(), Some(log));
    let targets: Vec<String> = crate::robot::route::dial_targets("github.com")
        .unwrap()
        .into_iter()
        .map(|t| t.ip)
        .collect();
    assert_eq!(targets, vec!["9.9.9.9".to_string()], "坏 content/intent 不应连坐 ips");
    assert_eq!(intent_of("collector.github.com", "/"), None, "坏分诊表按空表");
    {
        let got = lines.lock().unwrap();
        assert!(got.iter().any(|l| l.contains("routes.content")), "{got:?}");
        assert!(got.iter().any(|l| l.contains("去向名")), "{got:?}");
    }

    crate::robot::route_store::install_seed_routes();
    let _ = std::fs::remove_dir_all(&dir);
}