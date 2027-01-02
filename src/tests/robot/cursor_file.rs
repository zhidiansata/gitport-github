//! `.cache/cursors.json` 与 `.cache/encoding.json` 分文件格式、装载与落盘测试。

use super::*;

fn cursors_file(dir: &Path) -> PathBuf {
    dir.join(".cache").join("cursors.json")
}

fn encoding_file(dir: &Path) -> PathBuf {
    dir.join(".cache").join("encoding.json")
}

/// 两个解析入口共用的严格形状：坏 JSON、根非对象、值非字符串。
fn assert_strict_shape(f: &dyn Fn(&str) -> Result<(), String>) {
    assert!(f("not json").unwrap_err().contains("不是合法 JSON"));
    assert!(f("[]").unwrap_err().contains("根必须是 JSON 对象"));
    assert!(f(r#"{"github.com":123}"#).unwrap_err().contains("必须是字符串"));
}

#[test]
fn parse_entry_accepts_ip_and_ech_suffix() {
    assert_eq!(
        parse_entry("140.82.114.6"),
        Some(CursorEntry {
            ip: "140.82.114.6".to_string(),
            ech: None,
        })
    );
    assert_eq!(
        parse_entry(" 172.64.145.17 "),
        Some(CursorEntry {
            ip: "172.64.145.17".to_string(),
            ech: None,
        })
    );
    assert_eq!(
        parse_entry("172.64.145.17|ech:cloudflare-ech.com"),
        Some(CursorEntry {
            ip: "172.64.145.17".to_string(),
            ech: Some("cloudflare-ech.com".to_string()),
        })
    );
    // 空 ECH 名按无 ECH 处理。
    assert_eq!(
        parse_entry("172.64.145.17|ech:"),
        Some(CursorEntry {
            ip: "172.64.145.17".to_string(),
            ech: None,
        })
    );
    assert_eq!(parse_entry(""), None);
    assert_eq!(parse_entry("   "), None);
    assert_eq!(parse_entry("|ech:cloudflare-ech.com"), None);
}

#[test]
fn parse_cursor_file_is_strict_about_shape() {
    assert_strict_shape(&|raw| parse_cursor_file(raw).map(|_| ()));
    let ok = parse_cursor_file(
        r#"{"github.com":"140.82.114.6","pixiv":"1.2.3.4|ech:ech.example","empty":"  "}"#,
    )
    .unwrap();
    assert_eq!(ok.len(), 2, "空值应丢弃");
    assert_eq!(ok["github.com"].ip, "140.82.114.6");
    assert_eq!(ok["pixiv"].ech.as_deref(), Some("ech.example"));
}

#[test]
fn parse_encoding_file_is_strict_about_shape() {
    assert_strict_shape(&|raw| parse_encoding_file(raw).map(|_| ()));
    let ok = parse_encoding_file(r#"{"GITHUB.COM":"gzip","x.example":"br"}"#).unwrap();
    assert_eq!(ok.len(), 2);
    assert_eq!(ok["github.com"], "gzip", "压缩表域名字母转小写");
    assert_eq!(ok["x.example"], "br");
}

#[test]
fn init_filters_stale_and_content_keys_and_writes_only_cursor_file() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let keys = crate::resolver::cursor_keys();
    assert!(keys.len() >= 2, "种子表应有多个串发路由键");
    let first = keys[0].clone();
    let last = keys[keys.len() - 1].clone();
    let dir = crate::base::tests::test_tmpdir("canonical");
    let cursor_raw = format!(
        r#"{{"stale/key":"9.9.9.9","raw.githubusercontent.com":"185.199.108.133","{last}":"1.1.1.1","{first}":"140.82.114.6|ech:ech.example"}}"#
    );
    let encoding_raw = "{\n  \"github.com\": \"gzip\"\n}\n";
    std::fs::create_dir_all(dir.join(".cache")).unwrap();
    std::fs::write(cursors_file(&dir), &cursor_raw).unwrap();
    std::fs::write(encoding_file(&dir), encoding_raw).unwrap();

    init(&dir).unwrap();
    assert!(cursor_entry_of("stale/key").is_none(), "不在表内的键应过滤");
    assert!(
        cursor_entry_of("raw.githubusercontent.com").is_none(),
        "内容域键不得留在游标表"
    );
    assert_eq!(cursor_of(&first).as_deref(), Some("140.82.114.6"));
    assert_eq!(
        cursor_for(&first).unwrap().ech.as_deref(),
        Some("ech.example")
    );
    assert_eq!(cursor_of(&last).as_deref(), Some("1.1.1.1"));
    assert_eq!(encoding_of("github.com"), Encoding::Gzip);
    assert_eq!(
        std::fs::read_to_string(cursors_file(&dir)).unwrap(),
        cursor_raw,
        "启动加载不改写游标文件"
    );
    assert_eq!(
        std::fs::read_to_string(encoding_file(&dir)).unwrap(),
        encoding_raw,
        "启动加载不改写压缩文件"
    );

    // 提交一条新游标后：只重写游标文件，按可记游标键顺序输出，压缩文件原样不动。
    let entry = CursorEntry {
        ip: "140.82.114.6".to_string(),
        ech: Some("cloudflare-ech.com".to_string()),
    };
    cursor_commit(&last, &entry);
    flush();
    let saved = std::fs::read_to_string(cursors_file(&dir)).unwrap();
    let pos_first = saved.find(&format!("\"{first}\":")).unwrap();
    let pos_last = saved.find(&format!("\"{last}\":")).unwrap();
    assert!(pos_first < pos_last, "输出顺序应跟随路由键顺序: {saved}");
    assert!(
        saved.contains(&format!("\"{first}\": \"140.82.114.6|ech:ech.example\"")),
        "ECH 名随游标保存: {saved}"
    );
    assert!(
        saved.contains(&format!("\"{last}\": \"140.82.114.6|ech:cloudflare-ech.com\"")),
        "新提交游标带 ECH 名: {saved}"
    );
    assert!(!saved.contains("stale/key") && !saved.contains("raw.githubusercontent.com"));
    assert_eq!(
        std::fs::read_to_string(encoding_file(&dir)).unwrap(),
        encoding_raw,
        "写游标不得碰压缩文件"
    );

    // 清空游标只把游标文件写成空表，压缩文件原样保留。
    clear_cursors();
    flush();
    assert_eq!(cursor_of(&first), None);
    let saved = std::fs::read_to_string(cursors_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val, serde_json::json!({}), "游标应清空: {saved}");
    assert_eq!(
        std::fs::read_to_string(encoding_file(&dir)).unwrap(),
        encoding_raw,
        "清游标不得碰压缩文件"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_without_files_starts_empty_and_writes_nothing() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let dir = crate::base::tests::test_tmpdir("empty");
    init(&dir).unwrap();
    assert_eq!(cursor_of("github.com"), None);
    assert_eq!(encoding_of("github.com"), Encoding::Any);
    assert!(!cursors_file(&dir).exists(), "空起步不得先写游标文件");
    assert!(!encoding_file(&dir).exists(), "空起步不得先写压缩文件");

    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    flush();
    assert!(cursors_file(&dir).exists(), "首次记游标才落盘");
    assert!(!encoding_file(&dir).exists(), "记游标不得创建压缩文件");
    let cursors_before = std::fs::read_to_string(cursors_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&cursors_before).unwrap();
    assert_eq!(val["github.com"], "140.82.114.6", "{cursors_before}");

    assert!(note_encoding("github.com", Encoding::Gzip), "首次压缩结论应记录");
    flush();
    assert_eq!(
        std::fs::read_to_string(cursors_file(&dir)).unwrap(),
        cursors_before,
        "写压缩文件不得碰游标文件"
    );
    let saved = std::fs::read_to_string(encoding_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["github.com"], "gzip", "{saved}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_loads_each_file_independently() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let dir = crate::base::tests::test_tmpdir("only-encoding");
    std::fs::create_dir_all(dir.join(".cache")).unwrap();
    std::fs::write(encoding_file(&dir), r#"{"x.example":"br"}"#).unwrap();
    init(&dir).unwrap();
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(cursor_of("github.com"), None);
    assert!(!cursors_file(&dir).exists(), "缺游标文件不主动创建");
    let _ = std::fs::remove_dir_all(&dir);

    let dir = crate::base::tests::test_tmpdir("only-cursors");
    std::fs::create_dir_all(dir.join(".cache")).unwrap();
    std::fs::write(cursors_file(&dir), r#"{"github.com":"140.82.114.6"}"#).unwrap();
    init(&dir).unwrap();
    assert_eq!(cursor_of("github.com").as_deref(), Some("140.82.114.6"));
    assert_eq!(encoding_of("x.example"), Encoding::Any);
    assert!(!encoding_file(&dir).exists(), "缺压缩文件不主动创建");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_reports_bad_runtime_file() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let dir = crate::base::tests::test_tmpdir("bad");
    std::fs::create_dir_all(dir.join(".cache")).unwrap();
    std::fs::write(cursors_file(&dir), "{ 这不是 JSON").unwrap();

    let err = init(&dir).unwrap_err();
    assert!(err.contains("cursors.json"), "错误应带文件名: {err}");
    assert!(err.contains("不是合法 JSON"), "{err}");
    assert_eq!(
        std::fs::read_to_string(cursors_file(&dir)).unwrap(),
        "{ 这不是 JSON"
    );

    std::fs::write(cursors_file(&dir), "{}").unwrap();
    std::fs::write(encoding_file(&dir), r#"{"github.com": 123}"#).unwrap();
    let err = init(&dir).unwrap_err();
    assert!(err.contains("encoding.json"), "错误应带文件名: {err}");
    assert!(err.contains("必须是字符串"), "{err}");
    assert_eq!(
        std::fs::read_to_string(encoding_file(&dir)).unwrap(),
        r#"{"github.com": 123}"#
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn save_marks_dirty_extends_deadline_and_flush_writes_both_tables() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let dir = crate::base::tests::test_tmpdir("debounce-state");
    init(&dir).unwrap();
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    {
        let st = crate::base::lock(&SAVE_WAIT);
        assert!(st.dirty_cursors, "改游标应标记游标表待写");
        assert!(!st.dirty_encoding, "只改游标不得标记压缩表");
        assert!(st.deadline.is_some(), "应设置写盘截止时间");
    }
    let first_deadline = crate::base::lock(&SAVE_WAIT).deadline.unwrap();
    std::thread::sleep(std::time::Duration::from_millis(30));
    assert!(note_encoding("x.example", Encoding::Br));
    {
        let st = crate::base::lock(&SAVE_WAIT);
        assert!(st.dirty_cursors && st.dirty_encoding, "两张表都应待写");
        let deadline = st.deadline.unwrap();
        assert!(deadline > first_deadline, "新改动必须顺延截止时间");
    }
    assert!(!cursors_file(&dir).exists(), "未满 1 秒不得写盘");
    assert!(!encoding_file(&dir).exists(), "未满 1 秒不得写盘");

    flush();
    let saved = std::fs::read_to_string(cursors_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["github.com"], "140.82.114.6", "{saved}");
    let saved = std::fs::read_to_string(encoding_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["x.example"], "br", "{saved}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn save_worker_writes_dirty_tables_after_one_second_idle() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let dir = crate::base::tests::test_tmpdir("debounce-worker");
    init(&dir).unwrap();
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    assert!(note_encoding("x.example", Encoding::Br));
    assert!(!cursors_file(&dir).exists(), "改动后不立即写盘");
    assert!(!encoding_file(&dir).exists(), "改动后不立即写盘");
    let start = std::time::Instant::now();
    let deadline = start + std::time::Duration::from_secs(3);
    while !(cursors_file(&dir).exists() && encoding_file(&dir).exists()) {
        assert!(
            std::time::Instant::now() < deadline,
            "静置满 1 秒后应自动写盘"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(
        start.elapsed() >= std::time::Duration::from_millis(900),
        "静置未满 1 秒不应提前写盘"
    );
    let saved = std::fs::read_to_string(cursors_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["github.com"], "140.82.114.6", "{saved}");
    let saved = std::fs::read_to_string(encoding_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["x.example"], "br", "{saved}");
    let _ = std::fs::remove_dir_all(&dir);
}

// 压缩能力表

#[test]
fn encoding_table_states_and_unknown() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    clear_encoding_table();
    assert_eq!(encoding_of("unknown.example"), Encoding::Any);
    set_encoding_for_test("a.example", "br");
    set_encoding_for_test("b.example", "zstd");
    set_encoding_for_test("c.example", "gzip");
    set_encoding_for_test("d.example", "deflate");
    set_encoding_for_test("e.example", "none");
    assert_eq!(encoding_of("A.EXAMPLE"), Encoding::Br);
    assert_eq!(encoding_of("b.example"), Encoding::Zstd);
    assert_eq!(encoding_of("c.example"), Encoding::Gzip);
    assert_eq!(encoding_of("d.example"), Encoding::Deflate);
    // 未知旧值按未知处理。
    assert_eq!(encoding_of("e.example"), Encoding::Any);
    // 坏值与未知字符串按未知处理。
    set_encoding_for_test("f.example", "br;q=1");
    assert_eq!(encoding_of("f.example"), Encoding::Any);
    clear_encoding_table();
}

#[test]
fn note_encoding_records_once_and_keeps_cursor_file_untouched() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    crate::resolver::install_seed_routes();
    let dir = crate::base::tests::test_tmpdir("encoding");
    init(&dir).unwrap();
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    flush();
    let cursors_before = std::fs::read_to_string(cursors_file(&dir)).unwrap();
    assert!(note_encoding("x.example", Encoding::Br));
    assert!(!note_encoding("x.example", Encoding::Gzip), "已有结论不覆盖");
    assert!(!note_encoding("y.example", Encoding::Any), "Any 不记录");
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(encoding_of("y.example"), Encoding::Any);
    flush();
    assert_eq!(
        std::fs::read_to_string(cursors_file(&dir)).unwrap(),
        cursors_before,
        "写压缩文件不得碰游标文件"
    );
    let saved = std::fs::read_to_string(encoding_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["x.example"], "br", "{saved}");

    // 重启重新装载两个文件，两张表都恢复。
    init(&dir).unwrap();
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(cursor_of("github.com").as_deref(), Some("140.82.114.6"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn note_encoding_in_memory_never_overwrites() {
    let _g = crate::base::lock(&crate::server::pool::TEST_LOCK);
    clear_encoding_table();
    assert!(note_encoding_in_memory("x.example", Encoding::Br));
    assert!(!note_encoding_in_memory("x.example", Encoding::Gzip));
    assert!(!note_encoding_in_memory("y.example", Encoding::Any));
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(encoding_of("y.example"), Encoding::Any);
    clear_encoding_table();
}
