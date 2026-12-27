//! 机器人模块测试：内容域判定与尝试顺序。

use super::route::is_content;
use super::{dial_order, route};

/// 内容域/会话域二分：内容域（含下载域）归竞速；会话域单通道串发。
#[test]
fn host_classes_split_race_and_session() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join("gitport_host_class_seed");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    crate::robot::route_store::serial_load(&dir, Vec::new(), None);

    assert!(!is_content("github.com"));
    assert!(!is_content("api.github.com"), "api 也是会话域");
    // 只主站族标 session；githubassets 归竞速域。
    assert!(is_content("githubassets.com"));
    assert!(is_content("github.githubassets.com"));
    assert!(!is_content("github.io"));
    assert!(!is_content("githubapp.com"));

    assert!(is_content("raw.githubusercontent.com"));
    assert!(is_content("avatars.githubusercontent.com"));

    // codeload 已加进内容域名单，走竞速。
    assert!(is_content("codeload.github.com"));
    assert!(is_content("objects.githubusercontent.com"));
    assert!(is_content("release-assets.githubusercontent.com"));
    assert!(
        is_content("user-images.githubusercontent.com"),
        "图片 CDN 靠 content 通配走竞速"
    );
    assert!(is_content("media.githubusercontent.com"));
    // 只去 Fastly 边缘的子域（清单见 docs/CONFIG.md）。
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

/// 拨号顺序：纯按实测延迟升序；未测(0)的垫底并保持表序；游标不在此插队。
#[test]
fn dial_order_is_pure_latency_asc() {
    let _guard = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let mk = |ip: &str, latency: u64| route::NodeIp {
        ip: ip.into(),
        latency,
        ech: None,
    };
    let circle = vec![
        mk("1.1.1.1", 0),
        mk("2.2.2.2", 300),
        mk("3.3.3.3", 200),
        mk("4.4.4.4", 100),
    ];
    assert_eq!(dial_order(&circle), vec![3, 2, 1, 0]);
}
