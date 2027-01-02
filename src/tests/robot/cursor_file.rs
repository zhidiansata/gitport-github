//! `.cache/cursor.json` 文件格式与游标落盘测试。

use super::*;

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "gitport_cursor_file_{}_{tag}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn lock() -> std::sync::MutexGuard<'static, ()> {
    crate::pool::TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner())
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
    assert!(parse_cursor_file("not json").unwrap_err().contains("不是合法 JSON"));
    assert!(parse_cursor_file("[]").unwrap_err().contains("根必须是 JSON 对象"));
    assert!(parse_cursor_file(r#"{"github.com": 123}"#)
        .unwrap_err()
        .contains("必须是字符串"));
    let ok = parse_cursor_file(
        r#"{"github.com":"140.82.114.6","pixiv":"1.2.3.4|ech:ech.example","empty":"  "}"#,
    )
    .unwrap();
    assert_eq!(ok.len(), 2, "空值应丢弃");
    assert_eq!(ok["github.com"].ip, "140.82.114.6");
    assert_eq!(ok["pixiv"].ech.as_deref(), Some("ech.example"));
}

#[test]
fn init_filters_stale_and_content_keys_and_persists_canonical_order() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let keys = crate::resolver::cursor_keys();
    assert!(keys.len() >= 2, "种子表应有多个串发路由键");
    let first = keys[0].clone();
    let last = keys[keys.len() - 1].clone();
    let dir = tmpdir("canonical");
    let raw = format!(
        r#"{{"stale/key":"9.9.9.9","raw.githubusercontent.com":"185.199.108.133","{last}":"1.1.1.1","{first}":"140.82.114.6|ech:ech.example"}}"#
    );
    let cache = dir.join(".cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(cache.join("cursor.json"), &raw).unwrap();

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
    assert_eq!(
        std::fs::read_to_string(cache.join("cursor.json")).unwrap(),
        raw,
        "已有游标文件启动加载不改写"
    );

    // 提交一条新游标后：文件按可记游标键规范顺序输出，ECH 写 IP|ech:域名。
    let entry = CursorEntry {
        ip: "140.82.114.6".to_string(),
        ech: Some("cloudflare-ech.com".to_string()),
    };
    cursor_commit(&last, &entry);
    let saved = std::fs::read_to_string(cache.join("cursor.json")).unwrap();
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

    // 清空游标落盘为空对象。
    clear_cursors();
    assert_eq!(cursor_of(&first), None);
    assert_eq!(std::fs::read_to_string(cache.join("cursor.json")).unwrap(), "{\n}\n");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_without_cursor_file_starts_empty_and_writes_nothing() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let dir = tmpdir("empty");
    init(&dir).unwrap();
    assert_eq!(cursor_of("github.com"), None);
    let cursor_file = dir.join(".cache").join("cursor.json");
    assert!(!cursor_file.exists(), "空起步不得先写空文件");
    let route = crate::resolver::route_info("github.com").expect("github.com 在表内");
    cursor_note(&route, "140.82.114.6");
    assert!(cursor_file.exists(), "首次记游标才落盘");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn init_reports_bad_cursor_file() {
    let _g = lock();
    crate::resolver::install_seed_routes();
    let dir = tmpdir("bad");
    let cache = dir.join(".cache");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(cache.join("cursor.json"), "{ 这不是 JSON").unwrap();

    let err = init(&dir).unwrap_err();
    assert!(err.contains("不是合法 JSON"), "{err}");
    assert_eq!(
        std::fs::read_to_string(cache.join("cursor.json")).unwrap(),
        "{ 这不是 JSON"
    );

    std::fs::write(cache.join("cursor.json"), r#"{"github.com": 123}"#).unwrap();
    let err = init(&dir).unwrap_err();
    assert!(err.contains("必须是字符串"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}
