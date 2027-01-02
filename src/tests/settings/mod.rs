/// 目录清洗统一反斜杠并保留 UNC。
#[test]
fn normalize_dir_collapses_separators() {
    assert_eq!(normalize_dir("D:////下载////Programs"), "D:\\下载\\Programs");
    assert_eq!(normalize_dir("D:/下载/Programs/"), "D:\\下载\\Programs");
    assert_eq!(normalize_dir("D:\\"), "D:\\");
    assert_eq!(normalize_dir("\\\\server\\share\\"), "\\\\server\\share");
    assert_eq!(normalize_dir("  "), "");
}

fn parse_config(raw: &str) -> ConfigBlock {
    parse_settings(raw).unwrap().config
}

fn parse_state(raw: &str) -> StateBlock {
    parse_settings(raw).unwrap().state
}

fn parse_settings_err(raw: &str) -> String {
    match parse_settings(raw) {
        Ok(_) => panic!("应解析失败: {raw}"),
        Err(e) => e,
    }
}

fn test_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "gitport_settings_disk_{}_{tag}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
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
    "lastPac": "http://127.0.0.1:7811/proxy.pac"
  }
}"#;
    let cfg = parse_config(raw);
    assert_eq!(cfg.worker_mirrors.len(), 2, "镜像条目不得丢失");
    assert!(cfg.worker_mirrors.iter().any(|m| m.url.contains("187920")));
    assert_eq!(cfg.worker_mirrors[0].template, "", "空模板原样保留");
    assert_eq!(
        cfg.worker_mirrors.iter().find(|m| m.url.contains("187920")).unwrap().template,
        "{mirror}/{url}",
        "多出的 invalid 键应被忽略"
    );
    let st = parse_state(raw);
    assert!(st.github_pac, "githubPAC 应住在 state 分区");
    assert_eq!(st.last_pac, "http://127.0.0.1:7811/proxy.pac");
}

use super::*;

#[test]
fn save_emits_full_schema_in_canonical_order() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = test_dir("schema");
    init_exe_dir(&dir);
    let doc = SettingsDoc {
        config: ConfigBlock {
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
            light_theme: false,
        },
        state: StateBlock {
            github_pac: false,
            ..Default::default()
        },
    };
    write_doc(&doc).unwrap();
    let json = std::fs::read_to_string(dir.join("settings.json")).unwrap();
    // 顶层两区按固定顺序输出。
    let saved: serde_json::Value = serde_json::from_str(&json).unwrap();
    let keys: Vec<&str> = saved
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.as_str())
        .collect();
    assert_eq!(keys, vec!["config", "state"], "顶层两区顺序固定");
    // 写盘后回读须同值。
    let back = parse_settings(&json).unwrap();
    assert_eq!(back.config.win_rect, [1, 2, 3, 4]);
    assert_eq!(back.config.worker_mirrors.len(), 1);
    assert!(!back.state.github_pac);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn settings_strict_parse_rejects_bad_block_and_defaults_missing_keys() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_test(Vec::new(), Vec::new());
    // 任一区块不合法整份拒绝。
    let raw = r#"{"config":{"closeToTray":true,"mitm":true,"winRect":"oops"}}"#;
    let err = parse_settings_err(raw);
    assert!(err.contains("区块 config 不合法"), "应指明坏分区: {err}");
    let err = parse_settings_err("not json");
    assert!(err.contains("expected"), "非 JSON 应报语法错误: {err}");
    // 缺键按零值处理。
    let g = parse_settings(r#"{"config":{"closeToTray":true,"mitm":true}}"#).unwrap();
    assert!(g.config.close_to_tray && g.config.mitm);
    assert_eq!(g.config.win_rect, [0; 4]);
}

#[test]
fn settings_invalid_section_rejects_whole_file() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_test(Vec::new(), Vec::new());
    let raw = r#"{
            "config": {"mitm": true},
            "state": "oops"
        }"#;
    let err = parse_settings_err(raw);
    assert!(err.contains("区块 state 不合法"), "{err}");
    // 镜像地址值不合法不阻止装载，留给使用方处理。
    let raw = r#"{"config":{"mitm":true,"workerMirrors":[{"url":"http://bad.example"}]}}"#;
    let g = parse_settings(raw).unwrap();
    assert_eq!(g.config.worker_mirrors[0].url, "http://bad.example");
    let raw = r#"{"config":"oops"}"#;
    let err = parse_settings_err(raw);
    assert!(err.contains("区块 config 不合法"), "{err}");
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
    assert!(parse_settings(r#"{"config":{"workerMirrors":"oops","mitm":true}}"#).is_err());
}

/// 开关缺键归零，显式 true 保留。
#[test]
fn download_open_page_missing_is_off() {
    assert!(!parse_config("{}").download_open_page);
    assert!(!parse_config(r#"{"config":{"downloadOpenPage":false}}"#).download_open_page);
    assert!(parse_config(r#"{"config":{"downloadOpenPage":true}}"#).download_open_page);
    let err = parse_settings(r#"{"config":{"downloadOpenPage":"yes"}}"#).err().unwrap();
    assert!(err.contains("invalid type"), "{err}");
}

/// 开关缺键归零（暗色），显式 true 保留。
#[test]
fn light_theme_missing_is_dark() {
    assert!(!parse_config("{}").light_theme);
    assert!(!parse_config(r#"{"config":{"lightTheme":false}}"#).light_theme);
    assert!(parse_config(r#"{"config":{"lightTheme":true}}"#).light_theme);
    let err = parse_settings(r#"{"config":{"lightTheme":"yes"}}"#).err().unwrap();
    assert!(err.contains("invalid type"), "{err}");
}

/// 镜像条目只验 JSON 类型，坏 URL 原样装载，省略 on 视为关闭。
#[test]
fn worker_mirrors_schema_types_only() {
    for raw in [
        r#"{"config":{"workerMirrors":["https://only-url.example"]}}"#,
        r#"{"config":{"workerMirrors":"https://one.example"}}"#,
        r#"{"config":{"workerMirrors":123,"mitm":true}}"#,
    ] {
        assert!(
            parse_settings(raw).is_err(),
            "类型错应报错: {raw}"
        );
    }
    for raw in [
        r#"{"config":{"workerMirrors":[{"url":"http://plain.example"}]}}"#,
        r#"{"config":{"workerMirrors":[{"url":"https://trail.example/"}]}}"#,
        r#"{"config":{"workerMirrors":[{"url":"https://space.example/a b"}]}}"#,
        r#"{"config":{"workerMirrors":[{"url":" https://pad.example"}]}}"#,
    ] {
        assert_eq!(parse_config(raw).worker_mirrors.len(), 1, "坏 URL 应原样装载: {raw}");
    }
    let v = parse_config(r#"{"config":{"workerMirrors":[{"url":"https://no-on.example"}]}}"#);
    assert!(!v.worker_mirrors[0].on, "省略 on 归零");
}

/// UTF-8 BOM 按非法 JSON 报错。
#[test]
fn bom_is_rejected_strictly() {
    let err = parse_settings("\u{feff}{}").err().unwrap();
    assert!(err.contains("expected value"), "实际: {err}");
}

/// 设置不常驻内存：缺文件默认值，外部改盘立刻可见，修改立即落盘且只写两块。
#[test]
fn settings_read_fresh_from_disk_and_write_immediately() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = test_dir("fresh");
    init_exe_dir(&dir);
    assert!(!mitm().unwrap(), "缺文件按默认值");
    assert!(!close_to_tray().unwrap());

    let compact = r#"{"config":{"mitm":true,"winRect":[1,2,3,4],"closeToTray":false,"downloadPath":"","downloadDoneHideWindow":false,"downloadOpenPage":true,"workerMirrors":[]},"state":{"githubPAC":false,"proxyBackup":"","lastPac":""}}"#;
    let path = dir.join("settings.json");
    std::fs::write(&path, compact).unwrap();
    assert!(mitm().unwrap(), "直接改盘后下一次读取应立刻看到");

    // 同值不写盘，紧凑原样保留。
    set_mitm(true).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), compact, "值没变不写盘");

    // 值变立即写盘，不等不补写。
    set_mitm(false).unwrap();
    let saved = std::fs::read_to_string(&path).unwrap();
    assert!(saved.contains("    \"mitm\": false,"), "{saved}");
    let saved_doc: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(saved_doc["config"]["winRect"], serde_json::json!([1, 2, 3, 4]));
    assert!(saved_doc.get("encodingTable").is_none(), "设置不再写编码表: {saved}");
    let keys: Vec<&str> = saved_doc.as_object().unwrap().keys().map(|k| k.as_str()).collect();
    assert_eq!(keys, vec!["config", "state"]);

    // 写回后外部再改盘，下一次读取仍以盘上为准。
    let edited = saved.replace("\"mitm\": false", "\"mitm\": true");
    std::fs::write(&path, edited).unwrap();
    assert!(mitm().unwrap(), "不得有内存缓存挡住外部修改");
    let _ = std::fs::remove_dir_all(&dir);
}

/// 并发改不同字段不互相覆盖：写操作串行读改写。
#[test]
fn concurrent_updates_preserve_each_other() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = test_dir("concurrent");
    init_exe_dir(&dir);
    let a = std::thread::spawn(|| set_mitm(true));
    let b = std::thread::spawn(|| set_close_to_tray(true));
    let c = std::thread::spawn(|| set_light_theme(true));
    a.join().unwrap().unwrap();
    b.join().unwrap().unwrap();
    c.join().unwrap().unwrap();
    let doc = read_doc().unwrap();
    assert!(doc.config.mitm && doc.config.close_to_tray && doc.config.light_theme);
    let _ = std::fs::remove_dir_all(&dir);
}

/// 坏设置文件直接报错，悄悄用默认值顶替是不允许的。
#[test]
fn bad_settings_file_returns_error() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = test_dir("bad");
    init_exe_dir(&dir);
    let path = dir.join("settings.json");
    std::fs::write(&path, "{ broken").unwrap();
    let err = mitm().unwrap_err();
    assert!(err.contains("不是合法 JSON"), "{err}");
    let err = set_mitm(true).unwrap_err();
    assert!(err.contains("不是合法 JSON"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "{ broken", "坏文件不被覆盖");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn encoding_accept_intersects_client_ability() {
    use crate::server::encoding::Encoding;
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
