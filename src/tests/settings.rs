/// 目录清洗统一反斜杠并保留 UNC。
#[test]
fn normalize_dir_collapses_separators() {
    assert_eq!(normalize_dir("D:////下载////Programs"), "D:\\下载\\Programs");
    assert_eq!(normalize_dir("D:/下载/Programs/"), "D:\\下载\\Programs");
    assert_eq!(normalize_dir("D:\\"), "D:\\");
    assert_eq!(normalize_dir("\\\\server\\share\\"), "\\\\server\\share");
    assert_eq!(normalize_dir("  "), "");
}

fn parse_root(raw: &str) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    match root {
        serde_json::Value::Object(m) => Ok(m),
        _ => Err("根必须是 JSON 对象".to_string()),
    }
}

fn parse_block<T: serde::de::DeserializeOwned + Default>(
    raw: &str,
    key: &str,
    validate: fn(T) -> Result<T, String>,
) -> Result<T, String> {
    match parse_root(raw)?.get(key) {
        Some(v) => serde_json::from_value::<T>(v.clone())
            .map_err(|e| format!("区块 {key} 不合法: {e}"))
            .and_then(validate),
        None => Ok(T::default()),
    }
}

fn parse_config(raw: &str) -> ConfigBlock {
    parse_block(raw, "config", validate_config).unwrap()
}

fn parse_state(raw: &str) -> StateBlock {
    parse_block(raw, "state", plain).unwrap()
}

fn parse_last_ip(raw: &str) -> LastIpTable {
    parse_block(raw, "lastIp", plain).unwrap()
}

/// 模板解析往返不丢各分区。
#[test]
fn parse_keeps_mirrors() {
    let raw = r#"{
  "config": {
    "closeToTray": true,
    "mitm": true,
    "winRect": [523, 388, 1784, 1271],
    "downloadPath": "D:\\下载\\Programs",
    "downloadDoneHideWindow": true,
    "downloadOpenPage": true,
    "workerMirrors": [
      {"url": "https://gh-proxy.org", "on": true, "template": ""},
      {"url": "https://github.187920.xyz", "on": false, "template": "{mirror}/{url}", "invalid": true}
    ]
  },
  "state": {
    "githubPAC": true,
    "proxyBackup": "",
    "gitProxyBackup": "",
    "lastPac": "http://127.0.0.1:7811/proxy.pac"
  },
  "lastIp": {"github.com": "20.205.243.166"},
  "encodingTable": {"github.com": "gzip"}
}"#;
    let cfg = parse_config(raw);
    assert_eq!(cfg.worker_mirrors.len(), 2, "镜像条目不得丢失");
    assert!(cfg.worker_mirrors.iter().any(|m| m.url.contains("187920")));
    assert_eq!(cfg.worker_mirrors[0].template, "", "空模板原样保留");
    assert_eq!(
        cfg.worker_mirrors.iter().find(|m| m.url.contains("187920")).unwrap().template,
        "{mirror}/{url}",
        "旧档多出的 invalid 键应被忽略"
    );
    let st = parse_state(raw);
    assert!(st.github_pac, "githubPAC 应住在 state 分区");
    assert_eq!(st.last_pac, "http://127.0.0.1:7811/proxy.pac");
    let enc: EncodingTable = parse_block(raw, "encodingTable", plain).unwrap();
    assert_eq!(enc.get("github.com").map(String::as_str), Some("gzip"));
}

/// 备份判定只跳过本程序写入的 PAC。
#[test]
fn should_backup_foreign_pac_shapes() {
    let pac = "http://127.0.0.1:7811/proxy.pac";
    assert!(should_backup_foreign(
        "http://127.0.0.1:7890/proxy.pac",
        pac,
        ""
    ));
    assert!(!should_backup_foreign(pac, pac, ""));
    assert!(!should_backup_foreign(
        "http://127.0.0.1:9999/proxy.pac",
        pac,
        "http://127.0.0.1:9999/proxy.pac"
    ));
    assert!(!should_backup_foreign("", pac, ""));
}

/// 只清或还原本程序写入的 git 键。
#[test]
fn git_key_action_only_touches_ours() {
    let ours = "http://127.0.0.1:7810";
    // 本程序写入且无备份时清除。
    assert!(matches!(
        git_key_action(Some(ours), ours, ""),
        GitKeyAction::Unset
    ));
    // 本程序写入且有备份时还原。
    assert!(matches!(
        git_key_action(Some(ours), ours, "http://127.0.0.1:9999"),
        GitKeyAction::Restore(v) if v == "http://127.0.0.1:9999"
    ));
    // 其他来源的值不动。
    assert!(matches!(
        git_key_action(Some("http://127.0.0.1:9999"), ours, ""),
        GitKeyAction::Keep
    ));
    // 未设置时不动。
    assert!(matches!(git_key_action(None, ours, ""), GitKeyAction::Keep));
}

/// 清场只认 last_pac 记录。
#[test]
fn clear_only_exact_last_pac() {
    let ours = "http://127.0.0.1:7811/proxy.pac";
    assert!(pac_is_ours(ours, ours));
    assert!(
        !pac_is_ours("http://127.0.0.1:7890/proxy.pac", ours),
        "别家同形态不算我们的，退出时不许动"
    );
    // 换端口后仍识别上次写入值。
    assert!(pac_is_ours(
        "http://127.0.0.1:9999/proxy.pac",
        "http://127.0.0.1:9999/proxy.pac"
    ));
    // 无 last_pac 时按形状判定旧残留。
    assert!(pac_is_ours(ours, ""));
    assert!(!pac_is_ours("http://corp.example/pac.js", ""));
}

/// 只丢弃本程序写入的备份。
#[test]
fn restore_keeps_foreign_same_shape_backup() {
    let last = "http://127.0.0.1:7811/proxy.pac";
    assert!(
        !pac_is_ours("http://127.0.0.1:7890/proxy.pac", last),
        "同形态的别家备份必须还原，按形状丢掉等于备份白做"
    );
    assert!(!pac_is_ours("http://corp.example/pac.js", last));
    assert!(pac_is_ours(last, last), "上次写的自己不该还原(死 PAC)");
    // 旧配置按形状防止回写自身地址。
    assert!(pac_is_ours(last, ""));
    assert!(!pac_is_ours("http://corp.example/pac.js", ""));
}

use super::*;

#[test]
fn autostart_cmd_parse() {
    assert_eq!(
        parse_exe_path(r#""C:\x\a.exe" -tray"#),
        Some("C:\\x\\a.exe")
    );
    assert_eq!(
        parse_exe_path(r#""C:\no\such.exe" -tray"#),
        Some("C:\\no\\such.exe")
    );
    assert_eq!(parse_exe_path("C:\\x\\a.exe"), Some("C:\\x\\a.exe"));
    assert_eq!(parse_exe_path(""), None);
    assert_eq!(parse_exe_path("   "), None);
}

#[test]
fn is_our_pac_port_agnostic() {
    assert!(is_our_pac("http://127.0.0.1:7811/proxy.pac"));
    assert!(is_our_pac("https://127.0.0.1:9999/proxy.pac"));
    assert!(is_our_pac("http://127.0.0.1:65535/proxy.pac"));
    assert!(!is_our_pac("http://127.0.0.2:7811/proxy.pac"));
    assert!(!is_our_pac("http://127.0.0.1/proxy.pac")); // 无端口
    assert!(!is_our_pac("http://localhost:7811/proxy.pac")); // 非 127.0.0.1
    assert!(!is_our_pac("http://127.0.0.1:7811/other.pac"));
    assert!(!is_our_pac("http://example.com:7811/proxy.pac"));
    assert!(!is_our_pac(""));
    assert!(!is_our_pac("socks5://127.0.0.1:7811/proxy.pac"));
    assert!(!is_our_pac("http://127.0.0.1:78a1/proxy.pac")); // 端口非数字
    assert!(!is_our_pac("http://127.0.0.1:7811/proxy.pac?x=1"));
}

/// 路由表未装载时保留游标。
#[test]
fn last_ip_preserved_before_routes_load() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    // 空表表示路由未装载。
    crate::robot::route::install_test(Vec::new(), Vec::new());
    let raw = r#"{
            "config": {"closeToTray":true,"mitm":true,"winRect":[0,0,800,600]},
            "state": {"githubPAC":true},
            "lastIp": {"edge/content":"185.199.110.133","core/all":"20.27.177.114","empty/key":""}
        }"#;
    let cfg = parse_config(raw);
    assert!(cfg.close_to_tray && cfg.mitm, "其他字段被连坐");
    assert!(parse_state(raw).github_pac);
    let v = parse_last_ip(raw);
    // 保留非空游标，丢弃空串。
    let mut marks = v.0.to_vec();
    marks.sort();
    assert_eq!(
        marks,
        vec![
            ("core/all".to_string(), "20.27.177.114".to_string()),
            ("edge/content".to_string(), "185.199.110.133".to_string()),
        ],
        "路由表未装载时应保留非空游标并丢弃空串"
    );

    // 缺失视为空表。
    let cfg = parse_config(r#"{"config":{"mitm":true}}"#);
    assert!(cfg.mitm);
    assert!(parse_last_ip("{}").0.is_empty());
}

/// 路由表装载后只保留有效非空游标。
#[test]
fn last_ip_canonicalizes_once_routes_are_loaded() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
    let keys = crate::robot::route::cursor_keys();
    let first = keys[0].clone();
    let raw = format!(
        r#"{{"lastIp":{{"{first}":"140.82.114.6","core/all":"1.1.1.1","stale/key":"9.9.9.9","empty":" "}}}}"#
    );
    let v = parse_last_ip(&raw);
    assert_eq!(v.0, vec![(first, "140.82.114.6".to_string())]);
}

#[test]
fn save_emits_full_schema_in_canonical_order() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
    let keys = crate::robot::route::cursor_keys();
    let first = keys[0].clone();
    let cfg = ConfigBlock {
        close_to_tray: true,
        mitm: false,
        win_rect: [1, 2, 3, 4],
        download_path: String::new(),
        download_done_hide_window: false,
        download_open_page: true,
        worker_mirrors: vec![WorkerMirror {
            url: "https://my.worker".to_string(),
            on: true,
            template: String::new(),
        }],
    };
    let st = StateBlock {
        github_pac: false,
        ..Default::default()
    };
    let last_ip = LastIpTable::from_marks(vec![(first.clone(), "140.82.114.6".to_string())]);
    let mut g = LazySettings {
        raw: Some(Default::default()),
        saved_value: None,
        config: Some(cfg),
        state: Some(st),
        last_ip: Some(last_ip.clone()),
        encoding_table: Some(Default::default()),
    };
    let doc = build_doc(&mut g).unwrap();
    let json = format_settings(&doc);
    assert_eq!(
        json,
        format!(
            r#"{{
  "config": {{
    "closeToTray": true,
    "mitm": false,
    "winRect": [1, 2, 3, 4],
    "downloadPath": "",
    "downloadDoneHideWindow": false,
    "downloadOpenPage": true,
    "workerMirrors": [
      {{ "url": "https://my.worker", "on": true, "template": "" }}
    ]
  }},

  "state": {{
    "githubPAC": false,
    "proxyBackup": "",
    "gitProxyBackup": "",
    "lastPac": ""
  }},

  "lastIp": {{
    "{first}": "140.82.114.6"
  }},

  "encodingTable": {{}}
}}
"#
        ),
        "落盘应按模板排版并只写非空游标"
    );
    let saved: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(last_ip.0.len(), 1, "不得补齐全部路由键位");
    // 写盘后回读须同值。
    let back_cfg: ConfigBlock = parse_block(&json, "config", validate_config).unwrap();
    let back_st: StateBlock = parse_block(&json, "state", plain).unwrap();
    let back_ip: LastIpTable = parse_block(&json, "lastIp", plain).unwrap();
    assert_eq!(back_ip.0, last_ip.0);
    assert_eq!(back_cfg.win_rect, [1, 2, 3, 4]);
    assert_eq!(back_cfg.worker_mirrors.len(), 1);
    assert!(!back_st.github_pac);
    assert_eq!(saved["lastIp"][&first], "140.82.114.6");
}

#[test]
fn unloaded_sections_preserved_without_parsing() {
    let raw: serde_json::Map<String, serde_json::Value> = serde_json::from_str(
        r#"{
            "config": {"mitm": true, "winRect": [1, 2, 3, 4]},
            "state": {"githubPAC": true},
            "lastIp": {"github.com": "1.2.3.4"},
            "encodingTable": {"a.example": "br"}
        }"#,
    )
    .unwrap();
    let mut g = LazySettings {
        raw: Some(raw),
        saved_value: None,
        config: None,
        state: Some(StateBlock {
            github_pac: false,
            ..Default::default()
        }),
        last_ip: None,
        encoding_table: None,
    };
    let doc = build_doc(&mut g).unwrap();
    let json = format_settings(&doc);
    let saved: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(saved["config"]["mitm"], true, "未加载的 config 应原样带回");
    assert_eq!(saved["state"]["githubPAC"], false, "已加载的 state 应输出新值");
    assert_eq!(saved["lastIp"]["github.com"], "1.2.3.4");
    assert_eq!(saved["encodingTable"]["a.example"], "br");
    assert!(g.config.is_none(), "保存不应顺带加载 config");
    assert!(g.last_ip.is_none(), "保存不应顺带加载 lastIp");
    assert!(g.encoding_table.is_none(), "保存不应顺带加载 encodingTable");
}

/// 排版与键序变化不算内存值变化。
#[test]
fn compact_layout_with_same_values_is_unchanged_after_load() {
    let raw: serde_json::Map<String, serde_json::Value> = serde_json::from_str(
        r#"{"config":{"mitm":true,"winRect":[1,2,3,4],"closeToTray":false,"downloadPath":"","downloadDoneHideWindow":false,"downloadOpenPage":true,"workerMirrors":[]},"state":{"githubPAC":true},"lastIp":{},"encodingTable":{}}"#,
    )
    .unwrap();
    let doc = SettingsDoc {
        config: raw.get("config").unwrap().clone(),
        state: raw.get("state").unwrap().clone(),
        last_ip: raw.get("lastIp").unwrap().clone(),
        encoding_table: raw.get("encodingTable").unwrap().clone(),
    };
    let saved = serde_json::to_value(&doc).unwrap();
    let mut g = LazySettings {
        raw: Some(raw),
        saved_value: Some(saved.clone()),
        config: None,
        state: None,
        last_ip: None,
        encoding_table: None,
    };
    let _ = g.config();
    let current = serde_json::to_value(build_doc(&mut g).unwrap()).unwrap();
    assert_eq!(current, saved, "同值加载不得判成改动");
}

#[test]
fn empty_last_ip_serializes_as_empty_object() {
    let doc = SettingsDoc {
        config: empty_obj(),
        state: empty_obj(),
        last_ip: serde_json::to_value(LastIpTable::from_marks(vec![(
            "github.com".to_string(),
            String::new(),
        )]))
        .unwrap(),
        encoding_table: empty_obj(),
    };
    let json = format_settings(&doc);
    assert!(json.contains("  \"lastIp\": {},\n"), "{json}");
}

#[test]
fn bad_section_is_rejected_whole_and_other_sections_survive() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route::install_test(Vec::new(), Vec::new());
    // config 分区字段类型错误不影响其他分区。
    let raw = r#"{"config":{"closeToTray":true,"mitm":true,"winRect":"oops"},"lastIp":{"edge/io":"1.1.1.1"}}"#;
    let err = parse_block::<ConfigBlock>(raw, "config", validate_config).err().unwrap();
    assert!(err.contains("区块 config 不合法"), "应指明坏分区: {err}");
    assert!(!parse_last_ip(raw).0.is_empty(), "另一个好分区应保留");
    let err = parse_root("not json").unwrap_err();
    assert!(err.contains("expected"), "非 JSON 应报语法错误: {err}");
    // 缺键按零值处理。
    let cfg = parse_config(r#"{"config":{"closeToTray":true,"mitm":true}}"#);
    assert!(cfg.close_to_tray && cfg.mitm);
    assert_eq!(cfg.win_rect, [0; 4]);
    assert!(parse_last_ip("{}").0.is_empty());
}

#[test]
fn settings_sections_isolated() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route::install_test(Vec::new(), Vec::new());
    // 游标分区损坏不影响其他分区。
    let raw = r#"{
            "config": {
                "mitm": true,
                "workerMirrors": [{"url": "https://mirror.example", "on": true}]
            },
            "lastIp": "oops",
            "encodingTable": {"a.example": "br"}
        }"#;
    assert!(parse_block::<LastIpTable>(raw, "lastIp", plain).is_err());
    let cfg = parse_config(raw);
    assert!(cfg.mitm);
    let enc: EncodingTable = parse_block(raw, "encodingTable", plain).unwrap();
    assert_eq!(enc.get("a.example").map(String::as_str), Some("br"));
    assert_eq!(cfg.worker_mirrors.len(), 1);
    // 镜像地址非法只影响 config 分区。
    let raw = r#"{"config":{"mitm":true,"downloadPath":"D:\\x","workerMirrors":[{"url":"http://bad.example"}]},"encodingTable":{"a.example":"br"}}"#;
    let err = parse_block::<ConfigBlock>(raw, "config", validate_config).err().unwrap();
    assert!(err.contains("workerMirrors"), "{err}");
    let enc: EncodingTable = parse_block(raw, "encodingTable", plain).unwrap();
    assert_eq!(enc.get("a.example").map(String::as_str), Some("br"));
    // 分区类型错误互不影响。
    let raw = r#"{"config":"oops","lastIp":{"a.example":"1.1.1.1"},"encodingTable":{"a.example":"br"}}"#;
    assert!(parse_block::<ConfigBlock>(raw, "config", validate_config).is_err());
    assert!(parse_last_ip(raw).0.iter().any(|(k, _)| k == "a.example"));
    let enc: EncodingTable = parse_block(raw, "encodingTable", plain).unwrap();
    assert_eq!(enc.get("a.example").map(String::as_str), Some("br"));
}

/// 镜像表清洗保留原模板，不兜底。
#[test]
fn worker_mirrors_template_saved_as_given() {
    let norm = normalize_worker_mirrors(vec![
        WorkerMirror {
            url: " https://a.example/ ".to_string(),
            on: true,
            template: "{mirror}/{url}".to_string(),
        },
        WorkerMirror {
            url: "https://b.example".to_string(),
            on: true,
            template: "{mirror}/{url_noscheme}".to_string(),
        },
        WorkerMirror {
            url: "https://c.example".to_string(),
            on: false,
            template: String::new(),
        },
        WorkerMirror {
            url: "https://a.example".to_string(),
            on: false,
            template: "ignored".to_string(),
        },
    ])
    .unwrap();
    assert_eq!(norm.len(), 3, "同 URL 只留首条");
    assert_eq!(norm[0].url, "https://a.example");
    assert_eq!(norm[0].template, "{mirror}/{url}");
    assert_eq!(norm[1].template, "{mirror}/{url_noscheme}");
    assert_eq!(norm[2].template, "", "空模板保持为空，不默认成前缀");
}

#[test]
fn worker_mirrors_roundtrip() {
    // 正常清单回读 url 与启停状态。
    let v = parse_config(
        r#"{"config":{"workerMirrors":[{"url":"https://my.worker","on":true},{"url":"https://b.worker","on":false}]}}"#,
    );
    assert_eq!(v.worker_mirrors.len(), 2);
    assert_eq!(v.worker_mirrors[0].url, "https://my.worker");
    assert!(v.worker_mirrors[0].on);
    assert!(!v.worker_mirrors[1].on);
    assert_eq!(v.worker_mirrors[0].template, "", "缺 template 保持为空");
    // 缺键视为空注册表。
    let v2 = parse_config("{}");
    assert!(v2.worker_mirrors.is_empty());
    // 类型错误使 config 分区报错。
    assert!(parse_block::<ConfigBlock>(r#"{"config":{"workerMirrors":"oops","mitm":true}}"#, "config", validate_config).is_err());
}

/// 开关缺键归零，显式 true 保留。
#[test]
fn download_open_page_missing_is_off() {
    assert!(!parse_config("{}").download_open_page);
    assert!(!parse_config(r#"{"config":{"downloadOpenPage":false}}"#).download_open_page);
    assert!(parse_config(r#"{"config":{"downloadOpenPage":true}}"#).download_open_page);
    let err = parse_block::<ConfigBlock>(r#"{"config":{"downloadOpenPage":"yes"}}"#, "config", validate_config).err().unwrap();
    assert!(err.contains("invalid type"), "{err}");
}

/// 严格校验镜像条目，省略 on 视为关闭。
#[test]
fn worker_mirrors_strict_schema() {
    for raw in [
        r#"{"config":{"workerMirrors":["https://only-url.example"]}}"#,
        r#"{"config":{"workerMirrors":"https://one.example"}}"#,
        r#"{"config":{"workerMirrors":123,"mitm":true}}"#,
        r#"{"config":{"workerMirrors":[{"url":"http://plain.example"}]}}"#,
        r#"{"config":{"workerMirrors":[{"url":"https://trail.example/"}]}}"#,
        r#"{"config":{"workerMirrors":[{"url":"https://space.example/a b"}]}}"#,
        r#"{"config":{"workerMirrors":[{"url":" https://pad.example"}]}}"#,
    ] {
        assert!(
            parse_block::<ConfigBlock>(raw, "config", validate_config).is_err(),
            "应报错: {raw}"
        );
    }
    let v = parse_config(r#"{"config":{"workerMirrors":[{"url":"https://no-on.example"}]}}"#);
    assert!(!v.worker_mirrors[0].on, "省略 on 归零");
}

/// UTF-8 BOM 按非法 JSON 报错。
#[test]
fn bom_is_rejected_strictly() {
    let err = parse_root("\u{feff}{}").unwrap_err();
    assert!(err.contains("expected value"), "实际: {err}");
}

// gitconfig 文件编辑

/// gitconfig 测试样本。
const GITCFG_SAMPLE: &str = "[core]\n\trepositoryformatversion = 0\n\
[user]\n\tname = someone\n\
[http]\n\tproxy = http://127.0.0.1:9999\n\
[http \"https://github.com/\"]\n\tsslCAInfo = C:\\\\Users\\\\me\\\\ca.crt\n\
[http \"https://objects.githubusercontent.com/\"]\n\tsslCAInfo = C:\\\\Users\\\\me\\\\ca.crt\n";

/// 扫描读取键值，多值取最后。
#[test]
fn gitcfg_scan_reads_pairs_and_unescapes() {
    let pairs = super::git_scan_pairs(GITCFG_SAMPLE.as_bytes());
    let get = |k: &str| {
        pairs
            .iter()
            .find(|(name, _)| name == k)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(get("core.repositoryformatversion").as_deref(), Some("0"));
    assert_eq!(get("http.proxy").as_deref(), Some("http://127.0.0.1:9999"));
    // 键名小写，subsection 原样。
    assert_eq!(
        get("http.https://github.com/.sslcainfo").as_deref(),
        Some("C:\\Users\\me\\ca.crt"),
        "git 写文件的 \\\\ 转义要还原成真实路径"
    );
    // 多值键取最后。
    let two = "[http]\n\tproxy = a\n\tproxy = b\n";
    let pairs = super::git_scan_pairs(two.as_bytes());
    let last = pairs.iter().rev().find(|(k, _)| k == "http.proxy").unwrap();
    assert_eq!(last.1, "b");
}

/// 坏转义只忽略该行。
#[test]
fn gitcfg_ignores_malformed_lines() {
    let pairs = super::git_scan_pairs(b"[http]\n\tproxy = C:\\Users\\x\n\tkeep = 1\n");
    assert!(!pairs.iter().any(|(k, _)| k == "http.proxy"));
    assert!(pairs.iter().any(|(k, v)| k == "http.keep" && v == "1"));
    let pairs = super::git_scan_pairs(b"[http]\n\tproxy = \"unclosed\n");
    assert!(pairs.is_empty());
}

/// Set 替换最后一次出现并保留其余字节。
#[test]
fn gitcfg_set_replaces_last_and_keeps_rest() {
    let target = super::git_split_key("http.proxy").unwrap();
    let edit = super::GitEdit::Set("http://127.0.0.1:7810".into());
    let (out, changed) = super::git_edit_bytes(GITCFG_SAMPLE.as_bytes(), &target, &edit);
    assert!(changed);
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("proxy = http://127.0.0.1:7810\n"));
    assert!(!out.contains("http://127.0.0.1:9999"));
    // 未编辑行原样保留。
    assert!(out.contains("[core]\n\trepositoryformatversion = 0\n"));
    assert!(out.contains("[user]\n\tname = someone\n"));
    assert!(out.contains("sslCAInfo = C:\\\\Users\\\\me\\\\ca.crt\n"));
    // 同值设置无改动。
    let (_, changed) = super::git_edit_bytes(
        b"[http]\n\tproxy = http://127.0.0.1:7810\n",
        &target,
        &edit,
    );
    assert!(!changed);
}

/// Set 可在段内追加或新建段头。
#[test]
fn gitcfg_set_appends_and_creates_section() {
    let target = super::git_split_key("https.proxy").unwrap();
    let (out, changed) = super::git_edit_bytes(
        b"[https]\n\tkeep = 1\n[http]\n\ta = b\n",
        &target,
        &super::GitEdit::Set("http://127.0.0.1:7810".into()),
    );
    assert!(changed);
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "[https]\n\tkeep = 1\n\tproxy = http://127.0.0.1:7810\n[http]\n\ta = b\n"
    );
    // 段不存在时在文件尾新建。
    let target = super::git_split_key("http.https://objects.githubusercontent.com/.sslCAInfo").unwrap();
    let (out, changed) = super::git_edit_bytes(
        b"[core]\n\tok = 1\n",
        &target,
        &super::GitEdit::Set("C:\\gp\\ca.crt".into()),
    );
    assert!(changed);
    let out = String::from_utf8(out).unwrap();
    assert!(out.starts_with("[core]\n\tok = 1\n"));
    assert!(out.contains(
        "[http \"https://objects.githubusercontent.com/\"]\n\tsslcainfo = C:\\\\gp\\\\ca.crt\n"
    ));
}

/// Unset 删除最后出现，不存在不改文件。
#[test]
fn gitcfg_unset_removes_last_only() {
    let target = super::git_split_key("http.proxy").unwrap();
    let (out, changed) = super::git_edit_bytes(
        b"[http]\n\tproxy = mine\n\tproxy = ours\n\tkeep = 1\n",
        &target,
        &super::GitEdit::Unset,
    );
    assert!(changed);
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "[http]\n\tproxy = mine\n\tkeep = 1\n"
    );
    let (_, changed) = super::git_edit_bytes(
        b"[core]\n\tok = 1\n",
        &target,
        &super::GitEdit::Unset,
    );
    assert!(!changed);
}

/// 写入后读回应一致。
#[test]
fn gitcfg_roundtrip_set_read_unset() {
    let ours = "http://127.0.0.1:7810";
    let target = super::git_split_key("http.proxy").unwrap();
    let (out, _) = super::git_edit_bytes(
        GITCFG_SAMPLE.as_bytes(),
        &target,
        &super::GitEdit::Set(ours.into()),
    );
    let (out, _) = super::git_edit_bytes(&out, &target, &super::GitEdit::Unset);
    let pairs = super::git_scan_pairs(&out);
    assert!(!pairs.iter().any(|(k, v)| k == "http.proxy" && v == ours), "写完即删后不许残留");
    // 未编辑 CA 键往返无损。
    assert_eq!(
        pairs.iter().find(|(k, _)| k == "http.https://github.com/.sslcainfo").unwrap().1,
        "C:\\Users\\me\\ca.crt"
    );
}

/// 键名拆段不拆 URL 子节内的点。
#[test]
fn gitcfg_split_key_shapes() {
    assert_eq!(
        super::git_split_key("http.proxy"),
        Some(("http".into(), None, "proxy".into()))
    );
    assert_eq!(
        super::git_split_key("https.proxy"),
        Some(("https".into(), None, "proxy".into()))
    );
    assert_eq!(
        super::git_split_key("http.https://objects.githubusercontent.com/.sslCAInfo"),
        Some((
            "http".into(),
            Some("https://objects.githubusercontent.com/".into()),
            "sslcainfo".into()
        ))
    );
    assert_eq!(super::git_split_key("nopoint"), None);
    assert_eq!(super::git_split_key(".proxy"), None);
}

/// GIT_CA_KEYS 与解析键名精确一致。
#[test]
fn gitcfg_ca_keys_match_parsed_names() {
    for key in super::GIT_CA_KEYS {
        let (_, Some(sub), _) = super::git_split_key(key).unwrap() else {
            panic!("CA 键 {key:?} 拆不出子节");
        };
        // 子节原样写回，键名小写。
        let file = format!("[http \"{sub}\"]\n\tsslCAInfo = v\n");
        let names: Vec<String> = super::git_scan_pairs(file.as_bytes())
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert!(
            names.contains(&key.to_string()),
            "常量键 {key:?} 与解析输出 {names:?} 对不上"
        );
    }
}

/// 非 UTF-8 文件按行清理并保留其他字节。
#[test]
fn git_edit_preserves_gbk_config_bytes() {
    let ours = super::git_proxy_url();
    let ca = super::exe_dir().join("ca.crt").to_string_lossy().to_string();
    // 按 git 规则转义值。
    let escaped_ours = super::git_escape_value(&ours);
    let escaped_ca = super::git_escape_value(&ca);
    let gbk_name: [u8; 4] = [0xD5, 0xC5, 0xC8, 0xFD]; // "张三" 的 GBK 编码，不是合法 UTF-8

    let mut raw: Vec<u8> = Vec::new();
    raw.extend_from_slice(b"[user]\n\tname = ");
    raw.extend_from_slice(&gbk_name);
    raw.extend_from_slice(b"\n\temail = me@example.com\n");
    raw.extend_from_slice(b"[http]\n\tproxy = ");
    raw.extend_from_slice(escaped_ours.as_bytes());
    raw.extend_from_slice(b"\n");
    raw.extend_from_slice(b"[http \"https://github.com/\"]\n\tsslCAInfo = ");
    raw.extend_from_slice(escaped_ca.as_bytes());
    raw.extend_from_slice(b"\n");
    assert!(
        String::from_utf8(raw.clone()).is_err(),
        "夹具必须是真非 UTF-8"
    );

    let proxy_key = super::git_split_key("http.proxy").unwrap();
    let ca_key = super::git_split_key("http.https://github.com/.sslCAInfo").unwrap();
    let (out, changed) = super::git_edit_bytes(&raw, &proxy_key, &super::GitEdit::Unset);
    assert!(changed, "应清掉 http.proxy");
    let (out, changed) = super::git_edit_bytes(&out, &ca_key, &super::GitEdit::Unset);
    assert!(changed, "应清掉 sslCAInfo");
    let (again, changed) = super::git_edit_bytes(&out, &proxy_key, &super::GitEdit::Unset);
    assert!(!changed, "已清干净后再扫不应报告有改动");
    assert_eq!(out, again);

    let text = String::from_utf8_lossy(&out);
    assert!(!text.contains(&escaped_ours), "http.proxy 残留: {text}");
    assert!(!text.contains(&escaped_ca), "sslCAInfo 残留: {text}");
    assert!(text.contains("me@example.com"), "用户自己的键被误删: {text}");
    assert!(
        out.windows(gbk_name.len()).any(|w| w == gbk_name),
        "GBK 字节必须原样保留，不能被转码改写"
    );
}

// 压缩能力表

#[test]
fn encoding_table_states_and_unknown() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    super::clear_encoding_table();
    use crate::settings::Encoding;
    assert_eq!(super::encoding_of("unknown.example"), Encoding::Any);
    super::set_encoding_for_test("a.example", "br");
    super::set_encoding_for_test("b.example", "zstd");
    super::set_encoding_for_test("c.example", "gzip");
    super::set_encoding_for_test("d.example", "deflate");
    super::set_encoding_for_test("e.example", "none");
    assert_eq!(super::encoding_of("A.EXAMPLE"), Encoding::Br);
    assert_eq!(super::encoding_of("b.example"), Encoding::Zstd);
    assert_eq!(super::encoding_of("c.example"), Encoding::Gzip);
    assert_eq!(super::encoding_of("d.example"), Encoding::Deflate);
    // 旧版 none 按未知处理。
    assert_eq!(super::encoding_of("e.example"), Encoding::Any);
    // 坏值与未知字符串按未知处理。
    super::set_encoding_for_test("f.example", "br;q=1");
    assert_eq!(super::encoding_of("f.example"), Encoding::Any);
    super::clear_encoding_table();
}

#[test]
fn encoding_accept_intersects_client_ability() {
    use crate::settings::Encoding;
    // 按标记申请且不硬塞客户端不支持的编码。
    assert_eq!(
        Encoding::Br.accept_value(true, true, true, true),
        Some("br".to_string())
    );
    assert_eq!(Encoding::Br.accept_value(false, true, true, true), None);
    assert_eq!(
        Encoding::Zstd.accept_value(true, true, true, true),
        Some("zstd".to_string())
    );
    assert_eq!(
        Encoding::Gzip.accept_value(true, true, true, true),
        Some("gzip".to_string())
    );
    assert_eq!(
        Encoding::Deflate.accept_value(true, true, true, true),
        Some("deflate".to_string())
    );
    // 未知时发送与客户端能力的交集。
    assert_eq!(
        Encoding::Any.accept_value(true, true, true, true),
        Some("br, zstd, gzip, deflate".to_string())
    );
    assert_eq!(
        Encoding::Any.accept_value(true, false, true, false),
        Some("br, gzip".to_string())
    );
    assert_eq!(
        Encoding::Any.accept_value(false, true, false, false),
        Some("zstd".to_string())
    );
    assert_eq!(Encoding::Any.accept_value(false, false, false, false), None);
}

#[test]
fn save_waits_one_second_and_flushes_on_exit() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_settings_save_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let compact = r#"{"config":{"closeToTray":false,"mitm":false,"winRect":[0,0,0,0],"downloadPath":"","downloadDoneHideWindow":false,"downloadOpenPage":true,"workerMirrors":[]},"state":{"githubPAC":false,"proxyBackup":"","gitProxyBackup":"","lastPac":""},"lastIp":{},"encodingTable":{}}"#;
    let path = dir.join("settings.json");
    std::fs::write(&path, compact).unwrap();
    init_exe_dir(&dir);
    *settings() = LazySettings::default();

    set_mitm(true).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        compact,
        "改动后未静置满 1 秒不得写盘"
    );
    set_mitm(false).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1200));
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        compact,
        "值恢复原样后不应写盘"
    );

    set_mitm(true).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        compact,
        "1 秒内不得提前写盘"
    );
    std::thread::sleep(std::time::Duration::from_millis(1000));
    let saved = std::fs::read_to_string(&path).unwrap();
    assert!(saved.contains("    \"mitm\": true,"), "{saved}");
    assert!(saved.contains("    \"winRect\": [0, 0, 0, 0],"), "{saved}");
    assert!(saved.starts_with("{\n  \"config\": {\n"), "盘上必须是模板排版: {saved}");

    set_mitm(false).unwrap();
    flush();
    let saved = std::fs::read_to_string(&path).unwrap();
    assert!(saved.contains("    \"mitm\": false,"), "{saved}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn note_encoding_records_once_and_never_overwrites() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    super::clear_encoding_table();
    use crate::settings::Encoding;
    // 仅首次记录，已有结论不覆盖。
    assert!(super::note_encoding_in_memory("x.example", Encoding::Br));
    assert!(!super::note_encoding_in_memory("x.example", Encoding::Gzip));
    assert!(!super::note_encoding_in_memory("y.example", Encoding::Any));
    assert_eq!(super::encoding_of("x.example"), Encoding::Br);
    assert_eq!(super::encoding_of("y.example"), Encoding::Any);
    super::clear_encoding_table();
}
