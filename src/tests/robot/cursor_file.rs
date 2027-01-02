//! `.cache/runtime.json` 合并文件格式、游标与压缩能力落盘测试。

use super::*;

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "gitport_runtime_file_{}_{tag}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn lock() -> std::sync::MutexGuard<'static, ()> {
    crate::server::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner())
}

fn runtime_file(dir: &Path) -> PathBuf {
    dir.join(".cache").join("runtime.json")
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
fn parse_runtime_file_is_strict_about_shape() {
    assert!(parse_runtime_file("not json").unwrap_err().contains("不是合法 JSON"));
    assert!(parse_runtime_file("[]").unwrap_err().contains("根必须是 JSON 对象"));
    assert!(
        parse_runtime_file(r#"{"cursors":[]}"#)
            .unwrap_err()
            .contains("cursors 必须是 JSON 对象")
    );
    assert!(
        parse_runtime_file(r#"{"cursors":{"github.com":123}}"#)
            .unwrap_err()
            .contains("必须是字符串")
    );
    assert!(
        parse_runtime_file(r#"{"encoding":[]}"#)
            .unwrap_err()
            .contains("encoding 必须是 JSON 对象")
    );
    assert!(
        parse_runtime_file(r#"{"encoding":{"github.com":123}}"#)
            .unwrap_err()
            .contains("必须是字符串")
    );
    let ok = parse_runtime_file(
        r#"{"cursors":{"github.com":"140.82.114.6","pixiv":"1.2.3.4|ech:ech.example","empty":"  "},"encoding":{"GITHUB.COM":"gzip"}}"#,
    )
    .unwrap();
    assert_eq!(ok.cursors.len(), 2, "空值应丢弃");
    assert_eq!(ok.cursors["github.com"].ip, "140.82.114.6");
    assert_eq!(ok.cursors["pixiv"].ech.as_deref(), Some("ech.example"));
    assert_eq!(ok.encoding["github.com"], "gzip", "压缩表域名字母转小写");
}

#[test]
fn init_filters_stale_and_content_keys_and_persists_both_sections() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let keys = crate::resolver::cursor_keys();
    assert!(keys.len() >= 2, "种子表应有多个串发路由键");
    let first = keys[0].clone();
    let last = keys[keys.len() - 1].clone();
    let dir = tmpdir("canonical");
    let raw = format!(
        r#"{{"cursors":{{"stale/key":"9.9.9.9","raw.githubusercontent.com":"185.199.108.133","{last}":"1.1.1.1","{first}":"140.82.114.6|ech:ech.example"}},"encoding":{{"github.com":"gzip"}}}}"#
    );
    let cache = dir.join(".cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(runtime_file(&dir), &raw).unwrap();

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
        std::fs::read_to_string(runtime_file(&dir)).unwrap(),
        raw,
        "已有运行缓存文件启动加载不改写"
    );

    // 提交一条新游标后：文件按可记游标键规范顺序输出，ECH 写 IP|ech:域名，压缩表保留。
    let entry = CursorEntry {
        ip: "140.82.114.6".to_string(),
        ech: Some("cloudflare-ech.com".to_string()),
    };
    cursor_commit(&last, &entry);
    let saved = std::fs::read_to_string(runtime_file(&dir)).unwrap();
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
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["encoding"]["github.com"], "gzip", "写游标不得丢压缩表");

    // 清空游标落盘，压缩能力表原样保留。
    clear_cursors();
    assert_eq!(cursor_of(&first), None);
    let saved = std::fs::read_to_string(runtime_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["cursors"], serde_json::json!({}), "游标应清空: {saved}");
    assert_eq!(val["encoding"]["github.com"], "gzip", "清游标不得丢压缩表: {saved}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_without_runtime_file_starts_empty_and_writes_nothing() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let dir = tmpdir("empty");
    init(&dir).unwrap();
    assert_eq!(cursor_of("github.com"), None);
    assert_eq!(encoding_of("github.com"), Encoding::Any);
    let file = runtime_file(&dir);
    assert!(!file.exists(), "空起步不得先写空文件");
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    assert!(file.exists(), "首次记游标才落盘");
    assert!(note_encoding("github.com", Encoding::Gzip), "首次压缩结论应记录");
    let saved = std::fs::read_to_string(&file).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["cursors"]["github.com"], "140.82.114.6", "{saved}");
    assert_eq!(val["encoding"]["github.com"], "gzip", "写压缩表不得丢游标: {saved}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_reports_bad_runtime_file() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let dir = tmpdir("bad");
    let cache = dir.join(".cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(runtime_file(&dir), "{ 这不是 JSON").unwrap();

    let err = init(&dir).unwrap_err();
    assert!(err.contains("不是合法 JSON"), "{err}");
    assert_eq!(
        std::fs::read_to_string(runtime_file(&dir)).unwrap(),
        "{ 这不是 JSON"
    );

    std::fs::write(runtime_file(&dir), r#"{"cursors":{"github.com": 123}}"#).unwrap();
    let err = init(&dir).unwrap_err();
    assert!(err.contains("必须是字符串"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

// 压缩能力表

#[test]
fn encoding_table_states_and_unknown() {
    let _g = lock();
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
fn note_encoding_records_once_and_keeps_cursor_on_restart() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let dir = tmpdir("encoding");
    init(&dir).unwrap();
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    assert!(note_encoding("x.example", Encoding::Br));
    assert!(!note_encoding("x.example", Encoding::Gzip), "已有结论不覆盖");
    assert!(!note_encoding("y.example", Encoding::Any), "Any 不记录");
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(encoding_of("y.example"), Encoding::Any);
    let saved = std::fs::read_to_string(runtime_file(&dir)).unwrap();
    let val: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert_eq!(val["cursors"]["github.com"], "140.82.114.6", "写压缩表不得丢游标: {saved}");
    assert_eq!(val["encoding"]["x.example"], "br", "{saved}");

    // 重启重新装载合并文件，两张表都恢复。
    init(&dir).unwrap();
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(cursor_of("github.com").as_deref(), Some("140.82.114.6"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn note_encoding_in_memory_never_overwrites() {
    let _g = lock();
    clear_encoding_table();
    assert!(note_encoding_in_memory("x.example", Encoding::Br));
    assert!(!note_encoding_in_memory("x.example", Encoding::Gzip));
    assert!(!note_encoding_in_memory("y.example", Encoding::Any));
    assert_eq!(encoding_of("x.example"), Encoding::Br);
    assert_eq!(encoding_of("y.example"), Encoding::Any);
    clear_encoding_table();
}
