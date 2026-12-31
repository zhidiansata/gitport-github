use super::*;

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


// git 代理读写（真 git 进程）

/// 经 GIT_CONFIG_GLOBAL 隔离，走真 git 进程验证写入/读取/删除闭环。
#[test]
fn git_config_roundtrip_via_subprocess() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport_gitcfg_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::env::set_var("GIT_CONFIG_GLOBAL", dir.join(".gitconfig"));
    // 本机没有 git 时跳过（目标用户必有，测试机不强求）。
    let Ok(map) = super::git_map() else {
        eprintln!("本机无 git, 跳过 git config 闭环测试");
        std::env::remove_var("GIT_CONFIG_GLOBAL");
        return;
    };
    assert!(map.is_empty(), "新配置文件应无键值: {map:?}");
    let ours = "http://127.0.0.1:7810";
    // 写入并读回。
    super::git_edit("http.proxy", super::GitEdit::Set(ours.to_string())).unwrap();
    let map = super::git_map().unwrap();
    assert_eq!(super::git_get(&map, "http.proxy").as_deref(), Some(ours));
    // URL 子节键名与反斜杠路径经 git 转义往返无损。
    let ca_key = super::GIT_CA_KEYS[0];
    super::git_edit(ca_key, super::GitEdit::Set("C:\\gp\\ca.crt".to_string())).unwrap();
    let map = super::git_map().unwrap();
    assert_eq!(
        super::git_get(&map, ca_key).as_deref(),
        Some("C:\\gp\\ca.crt"),
        "URL 子节与反斜杠路径转义须由 git 保真"
    );
    // 删除后读不到，重复删除不算失败。
    super::git_edit("http.proxy", super::GitEdit::Unset).unwrap();
    super::git_edit(ca_key, super::GitEdit::Unset).unwrap();
    super::git_edit(ca_key, super::GitEdit::Unset).unwrap();
    let map = super::git_map().unwrap();
    assert!(super::git_get(&map, "http.proxy").is_none());
    assert!(super::git_get(&map, ca_key).is_none());
    std::env::remove_var("GIT_CONFIG_GLOBAL");
    let _ = std::fs::remove_dir_all(&dir);
}

