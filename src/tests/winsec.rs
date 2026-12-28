use super::*;
use std::process::Command;

/// 收紧后仅剩当前用户与 SYSTEM，无继承标记。
#[test]
fn acl_keeps_only_user_and_system() {
    let dir = std::env::temp_dir().join(format!("gitport_acl_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let f = dir.join("ca.key");
    std::fs::write(&f, b"x").unwrap();
    let p = f.to_string_lossy().to_string();
    restrict_to_current_user(&p).unwrap();

    let out = Command::new("icacls").arg(&p).output().unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    // 过滤非权限 ACE。
    let aces: Vec<&str> = text
        .lines()
        .filter(|l| l.contains(":(") && !l.contains("Mandatory Label"))
        .collect();
    assert_eq!(aces.len(), 2, "应只剩两条权限 ACE: {text}");
    assert!(
        aces.iter().all(|l| !l.contains("(I)")),
        "继承 ACE 应已断开: {text}"
    );
    assert!(
        text.contains("SYSTEM") || text.contains("S-1-5-18"),
        "SYSTEM 应保留: {text}"
    );
}
