//! git 全局代理与 CA 信任配置：写入、备份与还原。
use std::collections::HashMap;
use super::{exe_dir, schedule_save, settings};

/// git 使用的本地代理地址。
fn git_proxy_url() -> String {
    format!("http://127.0.0.1:{}", crate::base::proxy_port())
}

/// CA 信任键仅对 GitHub 作用域生效，键名须小写。
const GIT_CA_KEYS: &[&str] = &[
    "http.https://github.com/.sslcainfo",
    "http.https://codeload.github.com/.sslcainfo",
    "http.https://raw.githubusercontent.com/.sslcainfo",
    "http.https://objects.githubusercontent.com/.sslcainfo",
    "http.https://release-assets.githubusercontent.com/.sslcainfo",
    "http.https://media.githubusercontent.com/.sslcainfo",
];
const GIT_PROXY_KEYS: &[&str] = &["http.proxy", "https.proxy"];
/// 备份分隔符。
const GIT_BACKUP_SEP: char = '\u{1}';

// git 全局配置经 git 进程读写：--global 只圈全局文件，GIT_CONFIG_GLOBAL 亦生效。

/// git 命令不可用（未安装或不在 PATH）。
const ERR_NO_GIT: &str = "git 不可用";

/// --unset-all 对不存在键的退出码。
const GIT_EXIT_UNSET_MISSING: i32 = 5;

/// 运行 git config 子命令；spawn 失败归为 git 不可用。
fn git_run(args: &[&str]) -> Result<std::process::Output, String> {
    use std::os::windows::process::CommandExt;
    // 本程序是 GUI 进程，不压这个标志每次调 git 都会闪控制台黑框。
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    std::process::Command::new("git")
        .args(args)
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .map_err(|_| ERR_NO_GIT.to_string())
}

enum GitEdit {
    Set(String),
    Unset,
}

/// 读取单个 git 键。
fn git_get(map: &HashMap<String, String>, key: &str) -> Option<String> {
    map.get(key).cloned().filter(|v| !v.is_empty())
}

/// 读取全局 git 配置为键值表（git 进程 --list -z，键小写、后者覆盖前者）。
fn git_map() -> Result<HashMap<String, String>, String> {
    let out = git_run(&["config", "--global", "--list", "-z"])?;
    if !out.status.success() {
        return Err(format!(
            "git config --list 失败: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let mut m = HashMap::new();
    for entry in String::from_utf8_lossy(&out.stdout).split('\0') {
        let Some((key, value)) = entry.split_once('\n') else {
            continue;
        };
        m.insert(key.to_ascii_lowercase(), value.to_string());
    }
    Ok(m)
}

/// 写或删全局 git 键：--replace-all / --unset-all，值转义交由 git 处理。
fn git_edit(key: &str, edit: GitEdit) -> Result<(), String> {
    let unset = matches!(edit, GitEdit::Unset);
    let out = match &edit {
        GitEdit::Set(v) => git_run(&["config", "--global", "--replace-all", key, v.as_str()])?,
        GitEdit::Unset => git_run(&["config", "--global", "--unset-all", key])?,
    };
    // 键本就不存在视为已删除。
    if out.status.success() || (unset && out.status.code() == Some(GIT_EXIT_UNSET_MISSING)) {
        return Ok(());
    }
    let op = if unset { "删" } else { "写" };
    Err(format!(
        "git config {op} {key} 失败: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    ))
}

/// 判定 git 键应还原、清除还是不动。
fn git_key_action(current: Option<&str>, ours: &str, backup: &str) -> GitKeyAction {
    match current {
        Some(v) if v == ours => {
            if backup.is_empty() {
                GitKeyAction::Unset
            } else {
                GitKeyAction::Restore(backup.to_string())
            }
        }
        _ => GitKeyAction::Keep,
    }
}

enum GitKeyAction {
    Restore(String),
    Unset,
    Keep,
}

/// 开启 git 代理：备份原值并写入代理与 CA。
pub(crate) fn ensure_git_proxy() -> String {
    let map = match git_map() {
        Ok(m) => m,
        Err(_) => return "git 不可用, 跳过代理注入".to_string(),
    };
    let ours = git_proxy_url();
    let mut backups: Vec<String> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    for key in GIT_PROXY_KEYS {
        let cur = git_get(&map, key).unwrap_or_default();
        backups.push(if cur == ours { String::new() } else { cur });
    }
    let had_backup = backups.iter().any(|b| !b.is_empty());
    if had_backup {
        settings().state.git_proxy_backup = backups.join(&GIT_BACKUP_SEP.to_string());
    }
    for key in GIT_PROXY_KEYS {
        // 同值不重复写。
        if git_get(&map, key).as_deref() == Some(ours.as_str()) {
            continue;
        }
        if let Err(e) = git_edit(key, GitEdit::Set(ours.to_string())) {
            errors.push(format!("{key}: {e}"));
        }
    }
    let ca = exe_dir().join("ca.crt");
    if ca.exists() {
        let ca_str = ca.to_string_lossy().to_string();
        for key in GIT_CA_KEYS {
            // 不改动用户已有 CA 信任，已有值(含同值)一律不写。
            if git_get(&map, key).is_none() {
                if let Err(e) = git_edit(key, GitEdit::Set(ca_str.clone())) {
                    errors.push(format!("{key}: {e}"));
                }
            }
        }
    }
    if !errors.is_empty() {
        return format!("git 代理写入失败: {}", errors.join("; "));
    }
    if had_backup {
        "git 代理已接管(原配置已备份)".to_string()
    } else {
        "git 代理已接管".to_string()
    }
}

/// 关闭 git 代理：只清理本程序写入的值并还原备份。
pub(crate) fn remove_git_proxy() -> String {
    let map = match git_map() {
        Ok(m) => m,
        Err(_) => return "git 不可用, 跳过清理".to_string(),
    };
    let ours = git_proxy_url();
    let backups: Vec<String> = settings()
        .state
        .git_proxy_backup
        .split(GIT_BACKUP_SEP)
        .map(|s| s.to_string())
        .collect();
    let mut touched = false;
    for (i, key) in GIT_PROXY_KEYS.iter().enumerate() {
        let backup = backups.get(i).map(|s| s.as_str()).unwrap_or("");
        match git_key_action(git_get(&map, key).as_deref(), &ours, backup) {
            GitKeyAction::Restore(v) => {
                let _ = git_edit(key, GitEdit::Set(v));
                touched = true;
            }
            GitKeyAction::Unset => {
                let _ = git_edit(key, GitEdit::Unset);
                touched = true;
            }
            GitKeyAction::Keep => {}
        }
    }
    let ca_str = exe_dir().join("ca.crt").to_string_lossy().to_string();
    for key in GIT_CA_KEYS {
        if git_get(&map, key).as_deref() == Some(ca_str.as_str()) {
            let _ = git_edit(key, GitEdit::Unset);
            touched = true;
        }
    }
    let had_backup = !settings().state.git_proxy_backup.is_empty();
    if had_backup {
        settings().state.git_proxy_backup = String::new();
        schedule_save();
    }
    if touched {
        "git 代理已还原".to_string()
    } else {
        "git 代理无残留".to_string()
    }
}

#[cfg(test)]
#[path = "../tests/settings/git.rs"]
mod tests;
