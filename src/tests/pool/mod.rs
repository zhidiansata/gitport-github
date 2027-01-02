// TEST_LOCK 跨 await 保护全局路由表与连接池。
#![allow(clippy::await_holding_lock)]
use super::*;
use crate::base::LogFn;
use crate::robot::{cursor_note, cursor_of};
use crate::resolver::{self as route, build_node, encode_routes, load, parse_routes, seed_db};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

static TMP_SEQ: AtomicUsize = AtomicUsize::new(0);

fn tmpdir() -> PathBuf {
    let n = TMP_SEQ.fetch_add(1, Ordering::SeqCst);
    let d = std::env::temp_dir().join(format!("gitport_test_{}_{n}", std::process::id()));
    // 清理旧目录防残留干扰。
    let _ = std::fs::remove_dir_all(&d);
    if let Err(e) = std::fs::create_dir_all(&d) {
        panic!("测试临时目录创建失败 {d:?}: {e}");
    }
    d
}

/// 写入夹具种子并走真实装载路径。
fn write_seed_routes(dir: &std::path::Path) {
    std::fs::write(
        dir.join("routes.json"),
        include_str!("../fixtures/routes_seed.json"),
    )
    .unwrap();
}

/// 当前路由键的候选 IP 序列。
fn target_ips(host: &str) -> Vec<String> {
    route::candidates(host)
        .unwrap_or_default()
        .into_iter()
        .map(|t| t.ip)
        .collect()
}

/// 取 host 的路由身份（测试夹具表内必命中）。
fn info(host: &str) -> crate::resolver::RouteInfo {
    route::route_info(host).expect("路由身份应命中")
}

#[test]
fn bad_ip_value_loads_verbatim() {
    // 语义坏值照常装载，不改动原文件。
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    crate::resolver::install_test(Vec::new(), Vec::new());
    let raw = r#"{
  "ips": [
    {"ip": "1.2.3.4", "hosts": ["github.com"]},
    {"ip": "999.9.9.9", "hosts": ["github.com"]}
  ]
}"#;
    std::fs::write(dir.join("routes.json"), raw).unwrap();
    load(&dir, None).unwrap();
    assert_eq!(
        target_ips("github.com"),
        vec!["1.2.3.4".to_string(), "999.9.9.9".to_string()]
    );
    assert_eq!(std::fs::read_to_string(dir.join("routes.json")).unwrap(), raw);
    assert!(!dir.join("routes.json.bak").exists(), "不得生成备份");

    // 清场。
    write_seed_routes(&dir);
    load(&dir, None).unwrap();
}

/// 旧数组格式 routes 整表拒绝。
#[test]
fn old_format_routes_rejected_not_rebuilt() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    crate::resolver::install_test(Vec::new(), Vec::new());
    let old = r#"{
  "routes": [
    {"match": "(.*\\.)?github\\.com", "pac": "github.com", "plans": [{"ip": "9.9.9.1", "sni": "baidu.com"}]}
  ]
}"#;
    std::fs::write(dir.join("routes.json"), old).unwrap();
    let err = load(&dir, None).unwrap_err();
    assert!(!err.is_empty(), "旧格式结构不匹配应报错: {err}");
    assert!(route::route_for("github.com").is_none(), "不得按种子重建");
    assert_eq!(std::fs::read_to_string(dir.join("routes.json")).unwrap(), old);
    assert!(!dir.join("routes.json.bak").exists());
}

#[test]
fn former_direct_domains_now_pooled() {
    // 受管且有路由 IP 的域进入连接池。
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    crate::settings::save_worker_mirrors(Vec::new());
    crate::resolver::install_seed_routes();
    for host in [
        "objects-origin.githubusercontent.com",
        "uploads.github.com",
        "viewscreen.githubusercontent.com",
        "api.mcp.github.com",
    ] {
        assert!(route::is_managed(host), "{host} 应进代理");
        assert!(!target_ips(host).is_empty(), "{host} 应有路由 IP 边");
    }
    assert!(route::is_managed("github.com"), "普通域名照常进代理");
}

#[test]
fn healthy_start_reads_disk_only() {
    // 只使用磁盘路由表，不修改文件。
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    let raw = r#"{
  "ips": [{"ip": "9.9.9.9", "hosts": ["*.githubusercontent.com"]}],
  "routes": {"content": []}
}"#;
    std::fs::write(dir.join("routes.json"), raw).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();
    let log: LogFn = Arc::new(move |m: &str| sink.lock().unwrap().push(m.to_string()));
    load(&dir, Some(log)).unwrap();
    assert_eq!(
        target_ips("raw.githubusercontent.com"),
        vec!["9.9.9.9".to_string()],
        "只用磁盘表，内置表不补边"
    );
    assert!(
        !seen.lock().unwrap().iter().any(|l| l.contains("routes.json 无效")),
        "健康启动不该报错: {:?}",
        seen.lock().unwrap()
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("routes.json")).unwrap(),
        raw,
        "健康启动零写盘"
    );
    assert!(!dir.join("routes.json.bak").exists(), "健康启动不留备份");
}

#[test]
fn invalid_routes_rejected_and_leave_file_untouched() {
    // 文件缺失或损坏时直接报错拒绝，不装载也不写盘。
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    crate::resolver::install_test(Vec::new(), Vec::new());
    let err = load(&dir, None).unwrap_err();
    assert!(err.contains("文件不存在"), "{err}");
    assert!(target_ips("github.com").is_empty(), "缺文件不得装载");

    std::fs::write(dir.join("routes.json"), "{ 这不是 JSON").unwrap();
    let err = load(&dir, None).unwrap_err();
    assert!(err.contains("不是合法 JSON"), "错误应说明解析错误: {err}");
    assert!(target_ips("github.com").is_empty(), "坏 JSON 不得装载");
    assert_eq!(
        std::fs::read_to_string(dir.join("routes.json")).unwrap(),
        "{ 这不是 JSON",
        "坏文件一个字节不动"
    );
    assert!(!dir.join("routes.json.bak").exists(), "不得生成备份");

    write_seed_routes(&dir);
    load(&dir, None).unwrap();
}

/// 分诊表真源在 routes.json，非法行整表拒绝。
#[test]
fn intent_table_lives_in_routes_json() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let seed = crate::resolver::seed_db();
    assert_eq!(seed.intent_table.len(), 4, "种子应带四键分诊表");
    assert_eq!(seed.intent_table[0].intent, "intercept");

    // 未知去向名忽略，已知去向原样保留。
    let raw = r#"{
      "ips": [{"ip": "1.1.1.1", "hosts": ["github.com"]}],
      "intentTable": {
        "intercept": ["collector.github.com"],
        "bogus": ["x.com"],
        "cache": []
      }
    }"#;
    let parsed = parse_routes(raw);
    assert!(parsed.errors.is_empty(), "未知去向名不阻止解析: {:?}", parsed.errors);
    let intents: Vec<&str> = parsed
        .doc
        .intent_table
        .iter()
        .map(|r| r.intent.as_str())
        .collect();
    assert_eq!(intents, vec!["intercept", "cache"]);
    assert!(parsed.doc.intent_table[1].patterns.is_empty());

    // 回写应保留 intentTable 四行。
    crate::resolver::install_seed_routes();
    let out = encode_routes();
    assert!(out.contains("\"intentTable\""), "回写应带 intentTable 段: {out}");
    let parsed = parse_routes(&out);
    assert!(parsed.errors.is_empty(), "回写表应可解析: {:?}", parsed.errors);
    let re = parsed.doc;
    assert_eq!(re.intent_table, seed.intent_table, "回写往返分诊表应一致");
}

#[test]
fn encode_routes_roundtrip() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let nodes: Vec<route::IpNode> = [
        r#"{"ip":"1.2.3.4","sni":"baidu.com","hosts":["github.com"]}"#,
        r#"{"ip":"5.6.7.8","sni":"baidu.com","hosts":["github.com"]}"#,
        r#"{"ip":"185.199.110.133","hosts":["*.githubusercontent.com"]}"#,
    ]
    .iter()
    .map(|j| {
        let spec: route::IpSpec = serde_json::from_str(j).unwrap();
        build_node(spec)
    })
    .collect();
    route::install(nodes, seed_db().content);
    route::set_latency("1.2.3.4", 111);
    let b = encode_routes();
    // 镜像链只存 settings.json。
    assert!(!b.contains("\"mirrors\""), "镜像链不再落盘: {b}");
    assert!(!b.contains("\"mirrors_big\""), "大文件链不再落盘: {b}");
    assert!(!b.contains("\"pac\""), "pac 不再落盘: {b}");
    // 节点字段分行输出，hosts 数组保持单行。
    assert_eq!(
        b.lines()
            .filter(|l| l.trim_start().starts_with("\"ip\":"))
            .count(),
        3,
        "ip 键每节点一行: {b}"
    );
    assert_eq!(
        b.lines()
            .filter(|l| l.trim_start().starts_with("\"hosts\":"))
            .count(),
        3,
        "hosts 键每节点一行: {b}"
    );
    assert!(
        b.contains("\"latency\": 111"),
        "测速值应以标量挂在节点条目里: {b}"
    );
    assert!(
        b.contains("\"hosts\": [\"github.com\"]"),
        "节点 hosts 数组必须单行: {b}"
    );
    let parsed = parse_routes(&b);
    assert!(parsed.errors.is_empty(), "编码结果应可解析: {:?}", parsed.errors);
    let doc = parsed.doc;
    assert_eq!(
        doc.ips
            .iter()
            .find(|s| s.ip == "1.2.3.4")
            .and_then(|s| s.latency),
        Some(111),
        "测速值应可回读"
    );
    let back: serde_json::Value = serde_json::from_str(&b).unwrap();
    assert!(back.get("hosts").is_none(), "旧 hosts 段不落盘: {b}");
    let ips = back["ips"].as_array().expect("ips 应是数组");
    assert_eq!(ips.len(), 3);
    assert_eq!(ips[1]["ip"], "5.6.7.8");
    // 节点仅含 ip/hosts/latency。
    assert!(ips[0].get("sni").is_none() && ips[0].get("verify").is_none(), "{b}");
    // routes 段只记 content 名单。
    let routes = back["routes"].as_object().expect("routes 段应是对象");
    assert_eq!(routes.len(), 1, "只应剩 content 一组: {routes:?}");
    let content = routes
        .get("content")
        .and_then(|v| v.as_array())
        .expect("content 名单应是域名数组");
    assert!(
        content
            .iter()
            .any(|x| x.as_str().is_some_and(|s| s.starts_with("*.githubusercontent.com"))),
        "content 名单应原样保留内容通配规则(含括号排除): {routes:?}"
    );
    assert!(
        !b.contains("\"key\""),
        "旧 key/kind 数组写法不再落盘: {b}"
    );
    for k in routes.keys() {
        assert_eq!(
            b.lines()
                .filter(|l| l.trim_start().starts_with(&format!("\"{k}\"")))
                .count(),
            1,
            "分类 {k} 必须独占一行: {b}"
        );
    }
    assert_eq!(
        b.lines()
            .filter(|l| l.trim_start().starts_with("\"latency\":"))
            .count(),
        1,
        "latency 只挂有值的节点: {b}"
    );
}

#[test]
fn legacy_routes_array_rejects_whole_file() {
    // 旧数组格式 routes 段不合法，整份拒绝。
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::resolver::install_test(Vec::new(), Vec::new());
    let raw = r#"{"ips":[{"ip":"9.9.9.9","hosts":["github.com"]}],"routes":[{"key":"github.com","kind":"session"}]}"#;
    std::fs::write(dir.join("routes.json"), raw).unwrap();
    let err = load(&dir, None).unwrap_err();
    assert!(err.contains("字段类型不合法"), "{err}");
    assert!(target_ips("github.com").is_empty(), "坏表不得装载");
    assert_eq!(
        std::fs::read_to_string(dir.join("routes.json")).unwrap(),
        raw,
        "启动读取不改文件"
    );
    assert!(!dir.join("routes.json.bak").exists());
    write_seed_routes(&dir);
    load(&dir, None).unwrap();
}

#[test]
fn grouped_routes_format_readable_and_content_classed() {
    // content 标内容域竞速，其余串发。
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    let raw = r#"{
  "ips": [{"ip": "9.9.9.9", "hosts": ["github.com", "codeload.github.com"]}],
  "routes": {
    "content": ["codeload.github.com"]
  }
}"#;
    std::fs::write(dir.join("routes.json"), raw).unwrap();
    load(&dir, None).unwrap();
    assert_eq!(
        target_ips("github.com"),
        vec!["9.9.9.9".to_string()],
        "分组格式应能装表"
    );
    assert!(
        route::is_content("codeload.github.com"),
        "content 名单应落成竞速域"
    );
    assert!(
        !route::is_content("api.github.com"),
        "未标注的落成会话域"
    );
}

#[test]
fn cursor_park_is_memory_only_and_freezes_order() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    write_seed_routes(&dir);
    serial_load_noop(dir.as_path());
    crate::robot::cursor::init(&dir).unwrap();
    let route = info("github.com");
    let key = route.key.clone();
    let base = target_ips("github.com");
    assert!(base.len() >= 3, "初始表过小: {}", base.len());
    let head_before = base[0].clone();
    let target = base[2].clone();
    assert_ne!(head_before, target, "测试前提: 目标条目不在表头");
    let file_before = std::fs::read_to_string(dir.join("routes.json")).unwrap();
    cursor_note(&route, &target);
    // 驻留只改独立游标文件，routes.json 不写，候选顺序不变。
    assert_eq!(target_ips("github.com")[0], head_before, "候选顺序不变");
    assert_eq!(
        std::fs::read_to_string(dir.join("routes.json")).unwrap(),
        file_before,
        "游标驻留不写 routes.json"
    );
    let cursor_file = dir.join(".cache").join("cursor.json");
    let saved = std::fs::read_to_string(&cursor_file).unwrap();
    assert!(
        saved.contains(&format!("\"{key}\": \"{target}\"")),
        "游标应独立落盘 .cache/cursor.json: {saved}"
    );
    assert_eq!(
        cursor_of(&key).as_deref(),
        Some(target.as_str()),
        "游标应驻留 target"
    );
}

/// 装载 routes 表（辅助名避免与 resolver::load 冲突）。
fn serial_load_noop(dir: &std::path::Path) {
    load(dir, None).unwrap();
}

#[tokio::test]
async fn cursor_cleared_on_failure_then_park_on_success() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    write_seed_routes(&dir);
    load(&dir, None).unwrap();
    crate::robot::cursor::init(&dir).unwrap();
    let route = info("github.com");
    let key = route.key.clone();
    let base = target_ips("github.com");
    assert!(base.len() >= 6, "初始表过小: {}", base.len());
    let head = base[0].clone();
    let next = base[1].clone();

    // 先驻留 head，并给 head/next 实测延迟让排序可见。
    cursor_note(&route, &head);
    route::set_latency(&head, 100);
    route::set_latency(&next, 500);
    assert_eq!(
        cursor_of(&key).as_deref(),
        Some(head.as_str()),
        "前提: 游标驻留 head"
    );

    // 失败时删除游标并将该 IP 延迟清零：沉到已测延迟之后。
    crate::robot::mark_ip_bad(&route, &head);
    assert_eq!(
        cursor_of(&key),
        None,
        "失败后游标应删除, 下次按延迟重选"
    );
    let latency = crate::resolver::dial_targets_raw("github.com")
        .unwrap()
        .into_iter()
        .find(|n| n.ip == head)
        .unwrap()
        .latency;
    assert_eq!(latency, 0, "失败 IP 延迟应清 0 沉底");
    assert_eq!(
        target_ips("github.com")[0],
        next,
        "清零后应让位给已测延迟的候选"
    );

    // 成功驻留新游标；游标不改变延迟排序。
    cursor_note(&route, &next);
    assert_eq!(cursor_of(&key).as_deref(), Some(next.as_str()));
    let now = target_ips("github.com");
    assert_eq!(now[0], next, "记游标不应重排候选");
    let mut rest_before: Vec<String> = base
        .iter()
        .filter(|ip| ip.as_str() != head && ip.as_str() != next)
        .cloned()
        .collect();
    let mut rest_after: Vec<String> = now
        .iter()
        .filter(|ip| ip.as_str() != head && ip.as_str() != next)
        .cloned()
        .collect();
    rest_before.sort();
    rest_after.sort();
    assert_eq!(rest_before, rest_after, "其余候选顺序不应被游标改变");
}

/// 内容域成功不落游标。
#[test]
fn content_host_success_never_parks_cursor() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    write_seed_routes(&dir);
    load(&dir, None).unwrap();
    crate::robot::cursor::init(&dir).unwrap();
    let host = "raw.githubusercontent.com";
    let ip = target_ips(host)[0].clone();
    let route = info(host);
    let key = route.key.clone();
    cursor_note(&route, &ip);
    assert_eq!(
        cursor_of(&key),
        None,
        "内容域成功不该落游标(竞速选路无人读)"
    );
}

/// 串发重试沿候选找到可用 IP 并驻留。
#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn serial_dial_rotates_on_failure_and_parks_on_success() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    // 仅 127.0.0.2 监听，127.0.0.1 会被拒绝。
    let Ok(ln) = tokio::net::TcpListener::bind("127.0.0.2:0").await else {
        eprintln!("跳过: 本机绑不了 127.0.0.2(回环 /8 行为不同), 串发实测留给真机");
        return;
    };
    let port = ln.local_addr().unwrap().port();
    crate::robot::hands::set_dial_port(port);
    let dir = tmpdir();
    crate::settings::save_worker_mirrors(Vec::new());
    std::fs::write(
        dir.join("routes.json"),
        r#"{
  "ips": [
    {"ip": "127.0.0.1", "hosts": ["github.com"]},
    {"ip": "127.0.0.2", "hosts": ["github.com"]}
  ],
  "routes": {"content": []}
}"#,
    )
    .unwrap();
    load(&dir, None).unwrap();
    crate::robot::cursor::init(&dir).unwrap();
    let route = info("github.com");
    // 预置游标指向拒绝连接的地址：拨游标失败后清游标、报坏沉底，再按候选串发。
    cursor_note(&route, "127.0.0.1");
    assert_eq!(cursor_of(&route.key).as_deref(), Some("127.0.0.1"));

    let (conn, ip, _ech) = crate::robot::serial_leg("github.com", &route, false, None).await
    .expect("第二个候选能拨通");
    drop(conn);
    assert_eq!(ip, "127.0.0.2", "被拒的游标失效后应换到活着的候选");
    assert_eq!(
        cursor_of("github.com").as_deref(),
        Some("127.0.0.2"),
        "成功必须驻留新游标(下次从它起步)"
    );
    let saved = std::fs::read_to_string(dir.join(".cache").join("cursor.json")).unwrap();
    assert!(
        saved.contains("\"github.com\": \"127.0.0.2\""),
        "新游标应落盘: {saved}"
    );

    // 第二次直接从驻留 IP 起步，且不向解析器要候选。
    crate::resolver::reset_candidate_calls();
    let (conn, ip, _ech) = crate::robot::serial_leg("github.com", &route, false, None).await
    .expect("驻留后应直接命中");
    drop(conn);
    assert_eq!(ip, "127.0.0.2");
    assert_eq!(
        crate::resolver::candidate_calls(),
        0,
        "游标命中并成功时不得向解析器要候选"
    );
    crate::robot::hands::set_dial_port(0); // 复位，别影响别的测试
}

/// 内容域串发成功不记游标。
#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn content_domain_serial_dial_never_touches_cursor() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let Ok(ln) = tokio::net::TcpListener::bind("127.0.0.2:0").await else {
        eprintln!("跳过: 本机绑不了 127.0.0.2");
        return;
    };
    let port = ln.local_addr().unwrap().port();
    crate::robot::hands::set_dial_port(port);
    let dir = tmpdir();
    std::fs::write(
        dir.join("routes.json"),
        r#"{
  "ips": [
    {"ip": "127.0.0.1", "hosts": ["raw.githubusercontent.com"]},
    {"ip": "127.0.0.2", "hosts": ["raw.githubusercontent.com"]}
  ],
  "routes": {"content": ["raw.githubusercontent.com"]}
}"#,
    )
    .unwrap();
    load(&dir, None).unwrap();
    crate::robot::cursor::init(&dir).unwrap();
    let route = info("raw.githubusercontent.com");
    assert!(route.content);
    let (conn, ip, _ech) =
        crate::robot::serial_leg("raw.githubusercontent.com", &route, false, None).await
    .expect("内容域串发应拨通");
    drop(conn);
    assert_eq!(ip, "127.0.0.2");
    assert_eq!(
        crate::robot::cursor_entry_of(&route.key),
        None,
        "内容域不记游标"
    );
    assert!(
        !dir.join(".cache").join("cursor.json").exists(),
        "内容域成功不写游标文件"
    );
    crate::robot::hands::set_dial_port(0);
}

/// 种子表可直接装载使用。
#[test]
fn seeds_are_new_routes_format() {
    let seeds = seed_db();
    assert!(
        route::route_count() >= 10 || !seeds.ips.is_empty(),
        "种子节点不能为空"
    );
    let github_nodes: Vec<&route::IpSpec> = seeds
        .ips
        .iter()
        .filter(|n| n.hosts.iter().any(|h| h == "github.com"))
        .collect();
    assert!(!github_nodes.is_empty(), "主站种子 IP 不能为空");
    for spec in &seeds.ips {
        assert!(
            spec.ip.split('.').count() == 4
                && spec
                    .ip
                    .split('.')
                    .all(|s| s.parse::<u32>().map(|v| v <= 255).unwrap_or(false)),
            "种子每条 ip 都必须是单个点分地址: {}",
            spec.ip
        );
    }
    // 种子路由键与分类由 route 测试校验。
}

/// 种子表一 IP 一节点，codeload 单独成行。
#[test]
fn codeload_route_isolated_to_verified_ips() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let seeds = seed_db();
    assert!(
        seeds.ips.iter().all(|n| !n.ip.contains('-')),
        "种子表不许再用范围 IP，一个字典只放一个 IP"
    );
    let verified = ["20.27.177.114", "20.205.243.165"];
    let declared: Vec<&str> = seeds
        .ips
        .iter()
        .filter(|n| n.hosts.iter().any(|h| h == "codeload.github.com"))
        .map(|n| n.ip.as_str())
        .collect();
    assert_eq!(declared.len(), 2, "codeload 只该挂两个实测可用的 IP");
    assert!(verified.iter().all(|ip| declared.contains(ip)));

    // 加载路径须保留独立的 codeload 行。
    let first = tmpdir();
    write_seed_routes(&first);
    let mut dirs = vec![first];
    if let Ok(raw) = std::fs::read_to_string("dist/routes.json") {
        let d = tmpdir();
        std::fs::write(d.join("routes.json"), raw).unwrap();
        dirs.push(d);
    }
    for dir in &dirs {
        load(dir, None).unwrap();
        let hit = route::route_for("codeload.github.com").expect("codeload 应在表内");
        assert_eq!(
            hit.key, "codeload.github.com",
            "必须命中自己的行，不能蹭 github.com 裸键"
        );
        let targets = crate::resolver::dial_targets_raw("codeload.github.com").expect("应有候选");
        assert!(
            targets.iter().all(|t| verified.contains(&t.ip.as_str())),
            "codeload 候选混进了不对口 IP: {:?}",
            targets.iter().map(|t| &t.ip).collect::<Vec<_>>()
        );
    }
}

/// 镜像链不回写，落盘仅含 ips 与 routes。
#[test]
fn mirror_chains_no_disk_write() {
    let _g = TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    // 镜像只存在 settings 注册表。
    crate::resolver::install_seed_routes();
    let encoded = encode_routes();
    assert!(
        !encoded.contains("\"mirrors\""),
        "镜像不再回写落盘: {encoded}"
    );
    assert!(
        !encoded.contains("\"mirrors_small\""),
        "镜像不再回写落盘: {encoded}"
    );
    assert!(
        !encoded.contains("\"mirrors_big\""),
        "大文件链不再回写落盘: {encoded}"
    );
}
