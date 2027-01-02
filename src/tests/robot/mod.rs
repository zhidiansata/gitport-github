//! 机器人测试：内容域判定、候选 ECH 与游标记法。

use crate::resolver::is_content;

/// 内容域归竞速，会话域走串发。
#[test]
fn host_classes_split_race_and_session() {
    let _g = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();

    assert!(!is_content("github.com"));
    assert!(!is_content("api.github.com"), "api 也是会话域");
    // 主站族为会话域，githubassets 为内容域。
    assert!(is_content("githubassets.com"));
    assert!(is_content("github.githubassets.com"));
    assert!(!is_content("github.io"));
    assert!(!is_content("githubapp.com"));

    assert!(is_content("raw.githubusercontent.com"));
    assert!(is_content("avatars.githubusercontent.com"));

    // codeload 归内容域竞速。
    assert!(is_content("codeload.github.com"));
    assert!(is_content("objects.githubusercontent.com"));
    assert!(is_content("release-assets.githubusercontent.com"));
    assert!(
        is_content("user-images.githubusercontent.com"),
        "图片 CDN 靠 content 通配走竞速"
    );
    assert!(is_content("media.githubusercontent.com"));
    // Fastly 边缘子域清单见 docs/CONFIG.md。
    for h in [
        "docs.github.com",
        "support.github.com",
        "resources.github.com",
        "desktop.github.com",
        "pages.github.com",
        "skills.github.com",
        "archiveprogram.github.com",
        "socialimpact.github.com",
        "raw.github.com",
        "agent.github.com",
        "uploads.github.com",
        "api.mcp.github.com",
    ] {
        assert!(!is_content(h), "{h} 应归串发域");
    }
    assert!(is_content("raw.githubusercontent.com"));
}

/// 解析器给出的候选每项带 ECH 名；机器人记游标时把 IP 与 ECH 名一起写进文件。
#[test]
fn cursor_keeps_ech_name_from_resolver() {
    let _guard = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    assert_eq!(
        crate::resolver::ech_in_route("www.pixiv.net", "172.64.145.17").as_deref(),
        Some("cloudflare-ech.com"),
        "ECH 节点的候选必须带 ech"
    );
    assert_eq!(
        crate::resolver::ech_in_route("www.nodeseek.com", "104.18.42.239").as_deref(),
        Some("cloudflare-ech.com")
    );
    assert_eq!(
        crate::resolver::ech_in_route("github.com", "140.82.114.6"),
        None,
        "普通节点没有 ech"
    );
    assert_eq!(
        crate::resolver::ech_in_route("www.pixiv.net", "1.2.3.4"),
        None,
        "表外 IP 取不到 ech"
    );

    // 经机器人回执记游标：IP 与 ECH 名一起进内存与 `.cache/cursors.json`。
    let dir = std::env::temp_dir().join(format!(
        "gitport_cursor_ech_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    crate::robot::cursor_install_test(&dir, &[]);
    let route = crate::resolver::route_info("www.pixiv.net").expect("会话域");
    crate::robot::cursor_note(&route, "172.64.145.17");
    crate::runtime::flush();
    let entry = crate::robot::cursor_entry_of(&route.key).expect("应记游标");
    assert_eq!(entry.ip, "172.64.145.17");
    assert_eq!(entry.ech.as_deref(), Some("cloudflare-ech.com"));
    let saved = std::fs::read_to_string(dir.join(".cache").join("cursors.json")).unwrap();
    assert!(
        saved.contains("\"www.pixiv.net\": \"172.64.145.17|ech:cloudflare-ech.com\""),
        "游标文件应写 IP|ech:铺域名: {saved}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// 内容域不记游标，回执直接忽略。
#[test]
fn content_route_never_records_cursor() {
    let _guard = crate::server::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::resolver::install_seed_routes();
    let dir = std::env::temp_dir().join(format!(
        "gitport_cursor_content_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    crate::robot::cursor_install_test(&dir, &[]);
    let route = crate::resolver::route_info("avatars.githubusercontent.com").expect("内容域");
    assert!(route.content);
    crate::robot::cursor_note(&route, "185.199.108.133");
    assert_eq!(crate::robot::cursor_entry_of(&route.key), None);
    let _ = std::fs::remove_dir_all(&dir);
}
