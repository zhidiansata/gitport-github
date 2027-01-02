use super::*;

/// 构造并装载注入节点与 content 名单。
fn install_nodes(jsons: &[&str]) {
    let nodes: Vec<IpNode> = jsons
        .iter()
        .map(|j| {
            let spec: IpSpec = serde_json::from_str(j).expect("节点应可解析");
            crate::resolver::build_node(spec)
        })
        .collect();
    install(nodes, crate::resolver::seed_db().content);
}

/// 种子 content 名单须通过键校验。
#[test]
fn route_table_rows_all_valid() {
    let keys = crate::resolver::seed_db().content;
    let rows: Vec<RouteRow> = keys.iter().filter_map(|k| RouteRow::new(k, true).ok()).collect();
    assert_eq!(rows.len(), keys.len(), "种子 content 名单有写坏的");
    assert_eq!(
        keys,
        [
            "*.githubusercontent.com(cloud-camo,copilot-proxy,experiments,github,github-production-user-asset-6210df1e,render)",
            "*.githubassets.com",
            "githubassets.com",
            "*.pximg.net",
            "codeload.github.com"
        ]
    );
}

/// 通配 content 行须在节点 hosts 中有声明。
#[test]
fn content_wildcard_must_have_node_declaration() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    // 节点声明裸键与通配，均可拨出 IP。
    install_nodes(&[
        r#"{"ip":"9.9.9.9","hosts":["githubassets.com","*.githubassets.com"]}"#,
    ]);
    let naked = dial_targets_raw("githubassets.com").expect("裸域应命中");
    let sub = dial_targets_raw("github.githubassets.com").expect("子域应命中通配行");
    assert_eq!(naked[0].ip, "9.9.9.9", "裸域必须有出口");
    assert_eq!(sub[0].ip, "9.9.9.9", "子域命中通配行也必须有出口");
    assert!(!sub.is_empty(), "通配行拨号不能为空(否则 CSS 资源拉不下来)");
}

/// 括号排除把专属子域让给精确行。
#[test]
fn wildcard_exclusion_lets_detail_win() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"2.2.2.2","hosts":["github.com","*.github.com(api)"]}"#,
        r#"{"ip":"1.1.1.1","hosts":["api.github.com"]}"#,
    ]);
    assert_eq!(
        dial_targets_raw("api.github.com").expect("精确键应命中")[0].ip,
        "1.1.1.1",
        "通配括号排除 api，只剩精确行命中"
    );
    assert_eq!(
        dial_targets_raw("www.github.com").expect("通配兜底")[0].ip,
        "2.2.2.2"
    );
    assert_eq!(
        dial_targets_raw("github.com").expect("裸域命中")[0].ip,
        "2.2.2.2"
    );
    // 裸键只认自身。
    assert!(route_for("github.com").is_some());
}


/// 裸键只认自身，`*.` 只认子域。
#[test]
fn star_row_wins_subdomains_on_tie() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"2.2.2.2","hosts":["github.com"]}"#,
        r#"{"ip":"1.1.1.1","hosts":["*.github.com"]}"#,
    ]);
    assert_eq!(
        dial_targets_raw("maintainers.github.com").expect("子域应命中")[0].ip,
        "1.1.1.1",
        "子域只命中 *.，裸键不罩子域"
    );
    assert_eq!(
        dial_targets_raw("github.com").expect("裸域应命中")[0].ip,
        "2.2.2.2"
    );
}

/// 裸键只认自身，`*.` 认任意级子域。
#[test]
fn key_covers_self_and_subdomains() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    assert!(route_for("github.com").is_some(), "裸域");
    assert!(route_for("www.github.com").is_some(), "一级子域");
    assert!(route_for("a.b.github.com").is_some(), "多级子域");
    assert!(route_for("xgithub.com").is_none(), "前缀相同但不是子域");
    assert!(route_for("github.com.evil.tld").is_none(), "不得当前缀");
    assert!(
        route_for("avatars.githubusercontent.com").is_some(),
        "*. 认子域"
    );
    assert!(
        route_for("githubusercontent.com").is_none(),
        "*. 不认裸域——和 (.*\\.) 语义一致"
    );
}

/// 明细行优先于父域通配。
#[test]
fn detail_key_beats_parent_wildcard() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    assert!(
        !is_content("render.githubusercontent.com"),
        "资产域明细行压过内容通配"
    );
    assert!(
        !is_content("github-production-user-asset-6210df1e.githubusercontent.com"),
        "渲染族明细行压过内容通配"
    );
    assert!(is_content("avatars.githubusercontent.com"), "其余仍内容域");
    assert!(is_managed("objects-origin.githubusercontent.com"));
    assert!(is_managed("avatars.githubusercontent.com"));
}

/// 括号排除的子域不落入父域通配。
#[test]
fn wildcard_exclusion_keeps_detail_rows_session() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"9.9.9.9","hosts":["*.githubusercontent.com(experiments,copilot-*)"]}"#,
        r#"{"ip":"1.1.1.1","hosts":["experiments.githubusercontent.com"]}"#,
    ]);
    // 通配本身仍覆盖未点名子域。
    assert!(is_content("avatars.githubusercontent.com"));
    // 排除子域落到自己的显式行。
    assert!(!is_content("experiments.githubusercontent.com"));
    assert_eq!(
        dial_targets_raw("experiments.githubusercontent.com").expect("应有显式行")[0].ip,
        "1.1.1.1"
    );
    // copilot-proxy 命中排除，落到通配自身 IP。
    assert!(!is_content("copilot-proxy.githubusercontent.com"));
    // 其他兄弟子域仍为内容域。
    assert!(is_content("objects.githubusercontent.com"));
}

/// 域名与 key 大小写不敏感。
#[test]
fn host_and_key_case_insensitive() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    assert!(route_for("api.GITHUB.com").is_some());
    assert!(route_for("GitHub.COM").is_some());
}

/// 分类由路由表显式声明。
#[test]
fn classification_is_hardcoded() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    assert!(is_content("a.githubusercontent.com"));
    assert!(is_content("githubassets.com"));
    assert!(!is_content("docs.github.com"), "docs 家族压过 session 通配");
    assert!(is_managed("docs.github.com"));
}

/// 全部路由域名进入 PAC 代理名单。
#[test]
fn pac_lists_proxy_only() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    let proxy = pac_lists();
    assert!(
        proxy.contains(&"githubusercontent.com".to_string()),
        "裸键进代理名单: {proxy:?}"
    );
    assert!(proxy.contains(&"github.com".to_string()));
}

/// 仅串发域记录游标。
#[test]
fn cursor_keys_follow_routes() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    let keys = cursor_keys();
    assert!(
        !keys.contains(&"codeload.github.com".to_string()),
        "codeload 已归入内容域，竞速选路不占游标键: {keys:?}"
    );
    assert!(
        keys.contains(&"docs.github.com".to_string()),
        "Fastly 边缘族占键"
    );
    assert!(
        !keys.contains(&"*.githubusercontent.com".to_string()),
        "内容域竞速选路, 游标无人读, 不占键位"
    );
    assert!(!keys.contains(&"githubassets.com".to_string()));
}

#[test]
fn serial_install_keeps_only_non_empty_known_cursors() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    let key = cursor_keys()[0].clone();
    crate::robot::cursor_install_test(std::path::Path::new("."), &[(key.clone(), String::new())]);
    assert_eq!(crate::robot::cursor_of(&key), None);
    crate::robot::cursor_install_test(
        std::path::Path::new("."),
        &[(key.clone(), "1.1.1.1".to_string())],
    );
    assert_eq!(
        crate::robot::cursor_of(&key).as_deref(),
        Some("1.1.1.1")
    );
}

/// 校验期拒绝非法路由键。
#[test]
fn invalid_rows_are_rejected() {
    let bad = |key: &str| RouteRow::new(key, false).is_err();
    assert!(bad(""), "空键");
    assert!(bad("example"), "没有点，不像域名");
    assert!(bad("https://x.com"), "带协议");
    assert!(bad("x.com/path"), "带路径");
    assert!(bad("a.*.com"), "星号只能在开头");
    assert!(bad("*."), "缺域名");
    assert!(!bad("x.com"), "正常键必须接受");
    assert!(!bad("*.x.com"), "子域键必须接受");
}

/// 测速目标只给纯 IP：跳过 ECH、全内容域与空 IP，去重且不丢正常节点。
#[test]
fn probe_targets_are_pure_ips_with_skip_rules() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let node = |raw: &str| {
        crate::resolver::build_node(serde_json::from_str::<IpSpec>(raw).unwrap())
    };
    install(
        vec![
            node(r#"{"ip":"1.1.1.1","hosts":["github.com"]}"#),
            node(r#"{"ip":"2.2.2.2","hosts":["github.com"],"ech":"ech.example"}"#),
            node(r#"{"ip":"3.3.3.3","hosts":["raw.githubusercontent.com"]}"#),
            node(r#"{"ip":"4.4.4.4","hosts":["github.com","raw.githubusercontent.com"]}"#),
            node(r#"{"ip":"1.1.1.1","hosts":["github.com"]}"#),
            node(r#"{"ip":"","hosts":["github.com"]}"#),
        ],
        vec!["raw.githubusercontent.com".to_string()],
    );
    let targets: Vec<String> = probe_targets();
    assert_eq!(targets, vec!["1.1.1.1", "4.4.4.4"], "目标应只剩纯 IP 字符串");
    // 批量写结果：成功写毫秒，失败清零，表外 IP 忽略。
    apply_probe_results(&[
        ("1.1.1.1".to_string(), Some(120)),
        ("4.4.4.4".to_string(), None),
        ("9.9.9.9".to_string(), Some(50)),
    ]);
    let raw = dial_targets_raw("github.com").unwrap();
    let lat = |ip: &str| raw.iter().find(|n| n.ip == ip).unwrap().latency;
    assert_eq!(lat("1.1.1.1"), 120);
    assert_eq!(lat("4.4.4.4"), 0, "失败清零");
    install(vec![], Vec::new()); // 清场
}

/// 测速直写延迟，表外 IP 忽略。
#[test]
fn latency_note_and_sink_semantics() {
    let _g = crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    install(vec![crate::resolver::build_node(
        serde_json::from_str::<IpSpec>(
            r#"{"ip":"9.9.9.9","hosts":["github.com"]}"#,
        )
        .unwrap(),
    )], crate::resolver::seed_db().content);
    set_latency("9.9.9.9", 800);
    set_latency("9.9.9.9", 200);
    let lat = |ip: &str| {
        dial_targets_raw("github.com")
            .unwrap()
            .iter()
            .find(|t| t.ip == ip)
            .map(|t| t.latency)
            .unwrap_or(0)
    };
    assert_eq!(lat("9.9.9.9"), 200, "测速直写：后一次覆盖前一次");
    set_latency("8.8.8.8", 0);
    assert_eq!(lat("8.8.8.8"), 0, "表外 IP no-op 不炸");
    install(vec![], Vec::new()); // 清场
}

/// build_node 原样保留非标准 IP 字符串。
#[test]
fn build_node_keeps_non_single_ip_verbatim() {
    let spec = |ip: &str| serde_json::from_str::<IpSpec>(&format!(r#"{{"ip":"{ip}","hosts":["github.com"]}}"#)).unwrap();
    for ip in ["1.2.3.4", "1.2.3.9-7", "1.2.3.0-999", "999.1.1.1"] {
        assert_eq!(crate::resolver::build_node(spec(ip)).ip, ip);
    }
}

/// dial_targets 按路由键汇总候选 IP。
#[test]
fn dial_targets_dedup() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"1.1.1.1","hosts":["github.com"]}"#,
        r#"{"ip":"1.1.1.1","hosts":["github.com"]}"#,
        r#"{"ip":"2.2.2.2","hosts":["github.com"]}"#,
    ]);
    let t = dial_targets_raw("github.com").expect("应命中");
    assert_eq!(t.len(), 2, "同 IP 去重");
    assert_eq!(t[0].ip, "1.1.1.1");
    assert_eq!(t[1].ip, "2.2.2.2");
}

/// 表外域名返回 None。
#[test]
fn dial_targets_none_for_offtable_host() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[r#"{"ip":"1.1.1.1","hosts":["github.com"]}"#]);
    assert!(dial_targets_raw("github.com").is_some(), "在表内应有候选");
    assert!(dial_targets_raw("other.example").is_none(), "表外 = None");
}

/// 渲染族六域必须拨 k8s 边缘。
#[test]
fn render_family_dials_k8s_edge_not_fastly() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    const FAMILY: [&str; 5] = [
        "render.githubusercontent.com",
        "cloud-camo.githubusercontent.com",
        "github-production-user-asset-6210df1e.githubusercontent.com",
        "experiments.githubusercontent.com",
        "github.githubusercontent.com",
    ];
    for h in FAMILY {
        let row = route_for(h).expect("渲染族应有显式行");
        assert!(!row.content, "{h} 脱离内容竞速池");
        let targets = dial_targets_raw(h).expect("渲染族应有拨号边");
        assert!(!targets.is_empty(), "{h} 拨号边不应为空");
        for t in &targets {
            assert!(
                t.ip.starts_with("140.82."),
                "{h} 应拨 k8s 边缘, 实际拨 {}",
                t.ip
            );
        }
    }
    // Fastly 族保持原样。
    for h in [
        "raw.githubusercontent.com",
        "avatars.githubusercontent.com",
        "objects.githubusercontent.com",
        "release-assets.githubusercontent.com",
    ] {
        let targets = dial_targets_raw(h).expect("Fastly 族应有拨号边");
        assert!(
            targets.iter().any(|t| t.ip.starts_with("185.199.")),
            "{h} 应仍走 Fastly 池"
        );
        assert!(
            targets.iter().all(|t| !t.ip.starts_with("140.82.")),
            "{h} 不得混入 k8s 边"
        );
    }
    // 这些域归内容域但仍拨 k8s 边。
    for h in [
        "viewscreen.githubusercontent.com",
        "objects-origin.githubusercontent.com",
        "notebooks.githubusercontent.com",
    ] {
        let targets = dial_targets_raw(h).expect("既有渲染域应有拨号边");
        assert!(
            targets.iter().any(|t| t.ip.starts_with("140.82.")),
            "{h} 应仍拨 k8s 边缘"
        );
    }
}

/// ech 标志全链路保留并在回写时输出。
#[test]
fn ech_flag_flows_to_targets_and_survives_save() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"172.64.145.17","hosts":["www.pixiv.net"],"ech":"cloudflare-ech.com","latency":120}"#,
        r#"{"ip":"104.18.42.239","hosts":["www.pixiv.net"]}"#,
        r#"{"ip":"3.3.3.3","hosts":["www.pixiv.net"]}"#,
    ]);
    let targets = dial_targets_raw("www.pixiv.net").expect("应命中");
    assert_eq!(targets.len(), 3);
    assert_eq!(
        targets.iter().find(|t| t.ip == "172.64.145.17").unwrap().ech,
        Some("cloudflare-ech.com".into()),
        "ech 标志应原样到候选"
    );
    assert_eq!(
        targets.iter().find(|t| t.ip == "104.18.42.239").unwrap().ech,
        None,
        "缺 ech 键归 None"
    );
    assert_eq!(
        targets.iter().find(|t| t.ip == "3.3.3.3").unwrap().ech,
        None,
        "缺 ech 键归 None"
    );
    // 回写保留 ech 键。
    let saved = crate::resolver::encode_routes();
    assert!(saved.contains("\"ech\": \"cloudflare-ech.com\""), "回写应带 ech 键: {saved}");
    assert!(!saved.contains("\"ech\": \"\""), "空 ech 不应写盘: {saved}");
}

/// 候选按延迟升序排列，未测/清零垫底，同分保持原顺序；每项只带 IP 与 ECH 名。
#[test]
fn candidates_are_latency_sorted_with_ech_only() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"1.1.1.1","hosts":["github.com"]}"#,
        r#"{"ip":"2.2.2.2","hosts":["github.com"],"latency":300}"#,
        r#"{"ip":"3.3.3.3","hosts":["github.com"],"latency":200,"ech":"cloudflare-ech.com"}"#,
        r#"{"ip":"4.4.4.4","hosts":["github.com"],"latency":100}"#,
        r#"{"ip":"5.5.5.5","hosts":["github.com"],"latency":100}"#,
    ]);
    let got = candidates("github.com").expect("应命中");
    let ips: Vec<&str> = got.iter().map(|c| c.ip.as_str()).collect();
    assert_eq!(
        ips,
        vec!["4.4.4.4", "5.5.5.5", "3.3.3.3", "2.2.2.2", "1.1.1.1"],
        "延迟低在前，同分保原序，未测垫底"
    );
    let ech = got.iter().find(|c| c.ip == "3.3.3.3").unwrap();
    assert_eq!(ech.ech.as_deref(), Some("cloudflare-ech.com"));
    assert_eq!(got.iter().find(|c| c.ip == "4.4.4.4").unwrap().ech, None);
}

/// 报坏把该 IP 延迟清零并沉到候选末尾，其余顺序不变。
#[test]
fn report_bad_sinks_ip_in_candidates() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    install_nodes(&[
        r#"{"ip":"1.1.1.1","hosts":["github.com"],"latency":100}"#,
        r#"{"ip":"2.2.2.2","hosts":["github.com"],"latency":200}"#,
        r#"{"ip":"3.3.3.3","hosts":["github.com"],"latency":300}"#,
    ]);
    report_bad("1.1.1.1");
    let ips: Vec<String> = candidates("github.com")
        .unwrap()
        .into_iter()
        .map(|c| c.ip)
        .collect();
    assert_eq!(ips, vec!["2.2.2.2", "3.3.3.3", "1.1.1.1"]);
}
