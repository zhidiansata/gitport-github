/// 保存目录清洗：统一反斜杠、折叠连续分隔符、去尾（根除外）；UNC 开头保留。
#[test]
fn normalize_dir_collapses_separators() {
    assert_eq!(normalize_dir("D:////下载////Programs"), "D:\\下载\\Programs");
    assert_eq!(normalize_dir("D:/下载/Programs/"), "D:\\下载\\Programs");
    assert_eq!(normalize_dir("D:\\"), "D:\\");
    assert_eq!(normalize_dir("\\\\server\\share\\"), "\\\\server\\share");
    assert_eq!(normalize_dir("  "), "");
}

/// 旧档 parse 往返不得丢 workerMirrors 与其余字段。
#[test]
fn parse_keeps_mirrors() {
    let raw = r#"{
  "closeToTray": true,
  "mitm": true,
  "winRect": [523, 388, 1784, 1271],
  "githubPAC": true,
  "downloadPath": "D:\\下载\\Programs",
  "downloadDoneHideWindow": true,
  "proxyBackup": "",
  "gitProxyBackup": "",
  "lastPac": "http://127.0.0.1:7811/proxy.pac",
  "lastIp": {"github.com": "20.205.243.166"},
  "workerMirrors": [
    {"url": "https://gh-proxy.org", "on": true, "template": "", "invalid": false},
    {"url": "https://github.187920.xyz", "on": false, "template": "{mirror}/{url}", "invalid": false}
  ]
}"#;
    let f = parse(raw);
    assert_eq!(f.worker_mirrors.len(), 2, "镜像条目不得丢失");
    assert!(f.worker_mirrors.iter().any(|m| m.url.contains("187920")));
}

/// 备份判定：别家同形态 PAC 要备份，last_pac 与正要写的不算。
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

/// git 键的三态动作：我们写的才清/还原，别家或空一律不动。
#[test]
fn git_key_action_only_touches_ours() {
    let ours = "http://127.0.0.1:7810";
    // 我们写的 + 没备份 → 清除
    assert!(matches!(
        git_key_action(Some(ours), ours, ""),
        GitKeyAction::Unset
    ));
    // 我们写的 + 有备份 → 还原原值
    assert!(matches!(
        git_key_action(Some(ours), ours, "http://127.0.0.1:9999"),
        GitKeyAction::Restore(v) if v == "http://127.0.0.1:9999"
    ));
    // 别家的 → 不动
    assert!(matches!(
        git_key_action(Some("http://127.0.0.1:9999"), ours, ""),
        GitKeyAction::Keep
    ));
    // 没设 → 不动
    assert!(matches!(git_key_action(None, ours, ""), GitKeyAction::Keep));
}

/// 清场只认 last_pac，别家同形态不算我们的。
#[test]
fn clear_only_exact_last_pac() {
    let ours = "http://127.0.0.1:7811/proxy.pac";
    assert!(pac_is_ours(ours, ours));
    assert!(
        !pac_is_ours("http://127.0.0.1:7890/proxy.pac", ours),
        "别家同形态不算我们的，退出时不许动"
    );
    // 我们换过端口：上次写的那个仍是我们的
    assert!(pac_is_ours(
        "http://127.0.0.1:9999/proxy.pac",
        "http://127.0.0.1:9999/proxy.pac"
    ));
    // 旧配置没有 last_pac：退回形状判定，老版本残留仍可清
    assert!(pac_is_ours(ours, ""));
    assert!(!pac_is_ours("http://corp.example/pac.js", ""));
}

/// 备份还原：别家同形态的备份须还回，仅我们自己写过的才丢弃。
#[test]
fn restore_keeps_foreign_same_shape_backup() {
    let last = "http://127.0.0.1:7811/proxy.pac";
    assert!(
        !pac_is_ours("http://127.0.0.1:7890/proxy.pac", last),
        "同形态的别家备份必须还原，按形状丢掉等于备份白做"
    );
    assert!(!pac_is_ours("http://corp.example/pac.js", last));
    assert!(pac_is_ours(last, last), "上次写的自己不该还原(死 PAC)");
    // 旧配置：形状判定兜底，防把我们的旧地址写回系统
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

/// 路由表未装载时游标原样保留。
#[test]
fn last_ip_preserved_before_routes_load() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    // 装空表 = 路由还没装载。
    crate::robot::route::install_test(Vec::new(), Vec::new());
    let v = parse(
        r#"{"closeToTray":true,"mitm":true,"winRect":[0,0,800,600],"githubPAC":true,
                "lastIp":{"edge/content":"185.199.110.133","core/all":"20.27.177.114"}}"#,
    );
    assert!(v.close_to_tray && v.mitm && v.github_pac, "其他字段被连坐");
    // 对象形态顺序不保证，只验内容原样保留。
    let mut marks = v.last_ip.0.to_vec();
    marks.sort();
    assert_eq!(
        marks,
        vec![
            ("core/all".to_string(), "20.27.177.114".to_string()),
            ("edge/content".to_string(), "185.199.110.133".to_string()),
        ],
        "路由表未装载时应原样保留"
    );

    // 整段缺失 = 空表。
    let none = parse(r#"{"mitm":true}"#);
    assert!(none.mitm);
    assert!(none.last_ip.0.is_empty());
}

/// 路由表装好之后：按路由表顺序规范化，缺位补空串，表外旧键丢弃。
#[test]
fn last_ip_canonicalizes_once_routes_are_loaded() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
    let v = parse(r#"{"lastIp":{"core/all":"1.1.1.1","stale/key":"9.9.9.9"}}"#);
    let marks = v.last_ip.0.to_vec();
    let expect = crate::robot::route::cursor_keys();
    assert_eq!(marks.len(), expect.len(), "应铺满路由键位");
    assert_eq!(marks[0].0, expect[0]);
    assert!(
        marks.iter().all(|(k, _)| k != "stale/key"),
        "路由表外的旧键应丢: {marks:?}"
    );
    assert!(
        marks
            .iter()
            .all(|(_, ip)| ip != "1.1.1.1" && ip != "9.9.9.9"),
        "旧键的值不再沿用"
    );
}

#[test]
fn save_emits_full_schema_in_canonical_order() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route_store::install_seed_routes();
    let keys = crate::robot::route::cursor_keys();
    let first = keys[0].clone();
    let f = SettingsFile {
        close_to_tray: true,
        mitm: false,
        win_rect: [1, 2, 3, 4],
        github_pac: false,
        download_path: String::new(),
        download_done_hide_window: false,
        download_open_page: true,
        proxy_backup: String::new(),
        git_proxy_backup: String::new(),
        last_pac: String::new(),
        last_ip: LastIpTable::from_marks(vec![(first.clone(), "140.82.114.6".to_string())]),
        worker_mirrors: vec![WorkerMirror {
            url: "https://my.worker".to_string(),
            on: true,
            template: String::new(),
            invalid: false,
        }],
        encoding_table: std::collections::HashMap::new(),
    };
    let json = serde_json::to_string_pretty(&f).unwrap();
    let saved: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert!(saved.get("githubPAC").is_some(), "落盘键名必须是 githubPAC: {json}");
    assert!(saved.get("githubPac").is_none(), "不得写成 githubPac: {json}");
    assert_eq!(
        saved["lastIp"][&first], "140.82.114.6",
        "落盘应按路由键序且保留值:\n{json}"
    );
    assert_eq!(
        f.last_ip.0.len(),
        keys.len(),
        "落盘 schema 应覆盖全部路由键"
    );
    // 落盘 → 再读必须回同值（写读闭环）
    let back = parse(&json);
    assert_eq!(back.last_ip.0, f.last_ip.0);
    assert_eq!(back.win_rect, [1, 2, 3, 4]);
}

#[test]
fn bad_field_defaults_only_itself() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route::install_test(Vec::new(), Vec::new());
    // 一个字段类型写错：只记该字段错误并回退默认，其他字段照常生效。
    let parsed = parse_settings(
        r#"{"closeToTray":true,"mitm":true,"winRect":"oops","lastIp":{"edge/io":"1.1.1.1"}}"#,
    );
    assert!(
        parsed.errors.iter().any(|e| e.contains("winRect")),
        "错误信息应指明字段: {:?}",
        parsed.errors
    );
    assert!(parsed.settings.close_to_tray && parsed.settings.mitm, "好字段不得被连坐");
    assert_eq!(parsed.settings.win_rect, [0; 4], "坏字段回默认");
    assert!(!parsed.settings.last_ip.0.is_empty(), "另一个好分区应保留");
    let err = parse_err("not json");
    assert!(err.contains("expected"), "非 JSON 应报语法错误: {err}");
    // 漏键是合法默认值。
    let v = parse(r#"{"closeToTray":true,"mitm":true}"#);
    assert!(v.close_to_tray && v.mitm);
    assert_eq!(v.win_rect, [0; 4]);
    assert!(v.last_ip.0.is_empty());
}

#[test]
fn settings_sections_isolated() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::robot::route::install_test(Vec::new(), Vec::new());
    // 游标分区坏了，压缩记忆与镜像注册表分区照常生效。
    let parsed = parse_settings(
        r#"{
            "mitm": true,
            "lastIp": "oops",
            "encodingTable": {"a.example": "br"},
            "workerMirrors": [{"url": "https://mirror.example", "on": true}]
        }"#,
    );
    assert!(parsed.errors.iter().any(|e| e.contains("lastIp")));
    assert!(parsed.settings.mitm);
    assert!(parsed.settings.last_ip.0.is_empty());
    assert_eq!(
        parsed.settings.encoding_table.get("a.example").map(String::as_str),
        Some("br")
    );
    assert_eq!(parsed.settings.worker_mirrors.len(), 1);
    // 镜像注册表分区坏了，其他字段照常生效。
    let parsed = parse_settings(
        r#"{"mitm":true,"downloadPath":"D:\\x","workerMirrors":[{"url":"http://bad.example"}]}"#,
    );
    assert!(parsed.errors.iter().any(|e| e.contains("workerMirrors")));
    assert!(parsed.settings.mitm);
    assert_eq!(parsed.settings.download_path, "D:\\x");
    assert!(parsed.settings.worker_mirrors.is_empty());
}

#[test]
fn worker_mirrors_roundtrip() {
    // 正常清单：url + 启停状态原样回读
    let v = parse(
        r#"{"workerMirrors":[{"url":"https://my.worker","on":true},{"url":"https://b.worker","on":false}]}"#,
    );
    assert_eq!(v.worker_mirrors.len(), 2);
    assert_eq!(v.worker_mirrors[0].url, "https://my.worker");
    assert!(v.worker_mirrors[0].on);
    assert!(!v.worker_mirrors[1].on);
    // 缺键 = 空注册表
    let v2 = parse("{}");
    assert!(v2.worker_mirrors.is_empty());
    // 整段类型写坏：记录 workerMirrors 字段错误并回退空表，其他好字段保留。
    let parsed = parse_settings(r#"{"workerMirrors":"oops","mitm":true}"#);
    assert!(parsed.errors.iter().any(|e| e.contains("workerMirrors")));
    assert!(parsed.settings.mitm);
    assert!(parsed.settings.worker_mirrors.is_empty());
}

/// 下载时自动打开下载页：缺键按开，显式 false 尊重。
#[test]
fn download_open_page_defaults_on() {
    assert!(parse("{}").download_open_page);
    assert!(!parse(r#"{"downloadOpenPage":false}"#).download_open_page);
    assert!(parse(r#"{"downloadOpenPage":true}"#).download_open_page);
    let parsed = parse_settings(r#"{"downloadOpenPage":"yes"}"#);
    assert!(parsed.errors.iter().any(|e| e.contains("downloadOpenPage")));
    assert!(parsed.settings.download_open_page, "坏字段回默认开");
}

/// 严格镜像校验：纯字符串旧格式、裸值、非 https、尾斜杠、带空白均报错；省略 on 仍默认启用。
#[test]
fn worker_mirrors_strict_schema() {
    for raw in [
        r#"{"workerMirrors":["https://only-url.example"]}"#,
        r#"{"workerMirrors":"https://one.example"}"#,
        r#"{"workerMirrors":123,"mitm":true}"#,
        r#"{"workerMirrors":[{"url":"http://plain.example"}]}"#,
        r#"{"workerMirrors":[{"url":"https://trail.example/"}]}"#,
        r#"{"workerMirrors":[{"url":"https://space.example/a b"}]}"#,
        r#"{"workerMirrors":[{"url":" https://pad.example"}]}"#,
    ] {
        let parsed = parse_settings(raw);
        assert!(!parsed.errors.is_empty(), "应报错: {raw}");
    }
    let v = parse(r#"{"workerMirrors":[{"url":"https://no-on.example"}]}"#);
    assert!(v.worker_mirrors[0].on, "省略 on 应默认启用");
}

/// UTF-8 BOM 不再容忍：严格按 JSON 解析报错。
#[test]
fn bom_is_rejected_strictly() {
    let err = parse_err("\u{feff}{}");
    assert!(err.contains("expected value"), "实际: {err}");
}

// ---- gitconfig 文件编辑（替代 git.exe 子进程）----

/// 样本：含 gitport 会碰的键、用户内容与 git 转义路径。
const GITCFG_SAMPLE: &str = "[core]\n\trepositoryformatversion = 0\n\
[user]\n\tname = someone\n\
[http]\n\tproxy = http://127.0.0.1:9999\n\
[http \"https://github.com/\"]\n\tsslCAInfo = C:\\\\Users\\\\me\\\\ca.crt\n\
[http \"https://objects.githubusercontent.com/\"]\n\tsslCAInfo = C:\\\\Users\\\\me\\\\ca.crt\n";

/// 键值扫描读回：多值键取最后；键名还原完整形式；转义路径反转义。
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
    // 键名同 git config --list：key 部分小写，subsection 原样。
    assert_eq!(
        get("http.https://github.com/.sslcainfo").as_deref(),
        Some("C:\\Users\\me\\ca.crt"),
        "git 写文件的 \\\\ 转义要还原成真实路径"
    );
    // 多值键取最后（同 git --get）。
    let two = "[http]\n\tproxy = a\n\tproxy = b\n";
    let pairs = super::git_scan_pairs(two.as_bytes());
    let last = pairs.iter().rev().find(|(k, _)| k == "http.proxy").unwrap();
    assert_eq!(last.1, "b");
}

/// 坏转义与未闭合引号：只忽略该行，不拖累其他键。
#[test]
fn gitcfg_ignores_malformed_lines() {
    let pairs = super::git_scan_pairs(b"[http]\n\tproxy = C:\\Users\\x\n\tkeep = 1\n");
    assert!(!pairs.iter().any(|(k, _)| k == "http.proxy"));
    assert!(pairs.iter().any(|(k, v)| k == "http.keep" && v == "1"));
    let pairs = super::git_scan_pairs(b"[http]\n\tproxy = \"unclosed\n");
    assert!(pairs.is_empty());
}

/// Set：替换最后一次出现；未编辑的行字节级原样保留。
#[test]
fn gitcfg_set_replaces_last_and_keeps_rest() {
    let target = super::git_split_key("http.proxy").unwrap();
    let edit = super::GitEdit::Set("http://127.0.0.1:7810".into());
    let (out, changed) = super::git_edit_bytes(GITCFG_SAMPLE.as_bytes(), &target, &edit);
    assert!(changed);
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("proxy = http://127.0.0.1:7810\n"));
    assert!(!out.contains("http://127.0.0.1:9999"));
    // 未编辑行原样：core 段、user 段、CA 转义路径都在
    assert!(out.contains("[core]\n\trepositoryformatversion = 0\n"));
    assert!(out.contains("[user]\n\tname = someone\n"));
    assert!(out.contains("sslCAInfo = C:\\\\Users\\\\me\\\\ca.crt\n"));
    // 同值再 Set：无改动
    let (_, changed) = super::git_edit_bytes(
        b"[http]\n\tproxy = http://127.0.0.1:7810\n",
        &target,
        &edit,
    );
    assert!(!changed);
}

/// Set：段在键不在 → 追加进段内；段也不在 → 文件尾建段头 + 键行。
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
    // 段不在：文件尾建 [http "url"] 段头 + 键行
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

/// Unset：删最后一次出现；键不存在零改动（不许凭空创建文件内容）。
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

/// 往返：接管写入的键值，读回一致。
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
    // 未编辑的 CA 键往返无损。
    assert_eq!(
        pairs.iter().find(|(k, _)| k == "http.https://github.com/.sslcainfo").unwrap().1,
        "C:\\Users\\me\\ca.crt"
    );
}

/// 键名拆段：三种形态，URL 子节里的点不参与拆分。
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

/// GIT_CA_KEYS 与解析器输出的键名（key 一律小写）须精确一致。
#[test]
fn gitcfg_ca_keys_match_parsed_names() {
    for key in super::GIT_CA_KEYS {
        let (_, Some(sub), _) = super::git_split_key(key).unwrap() else {
            panic!("CA 键 {key:?} 拆不出子节");
        };
        // 子节原样写回段头（URL 大小写敏感），键行用 git 写法。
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

/// 非 UTF-8 .gitconfig：按行编辑仍清掉我们的键，GBK 字节原样留住。
#[test]
fn git_edit_preserves_gbk_config_bytes() {
    let ours = super::git_proxy_url();
    let ca = super::exe_dir().join("ca.crt").to_string_lossy().to_string();
    // 值按 git 真实写法转义生成（\ → \\）。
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

// ---------- 压缩能力表：三态查表、申请交集、观察去重 ----------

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
    // 旧档遗留 "none" 键：四态表查不到，按"不知道"（Any）处理。
    assert_eq!(super::encoding_of("e.example"), Encoding::Any);
    // 坏值/未知字符串按"不知道"处理。
    super::set_encoding_for_test("f.example", "br;q=1");
    assert_eq!(super::encoding_of("f.example"), Encoding::Any);
    super::clear_encoding_table();
}

#[test]
fn encoding_accept_intersects_client_ability() {
    use crate::settings::Encoding;
    // 五态按标记申请；客户端不支持则不硬塞。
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
    // 未知全发 br,zstd,gzip,deflate，仅客户端支持的进交集。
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
fn note_encoding_records_once_and_never_overwrites() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    super::clear_encoding_table();
    use crate::settings::Encoding;
    // 首次记下；重复记不覆盖；Any 不记；已有值不被别的结论改写。
    assert!(super::note_encoding_in_memory("x.example", Encoding::Br));
    assert!(!super::note_encoding_in_memory("x.example", Encoding::Gzip));
    assert!(!super::note_encoding_in_memory("y.example", Encoding::Any));
    assert_eq!(super::encoding_of("x.example"), Encoding::Br);
    assert_eq!(super::encoding_of("y.example"), Encoding::Any);
    super::clear_encoding_table();
}
