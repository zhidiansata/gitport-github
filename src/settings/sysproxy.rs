//! 系统代理接管：PAC 写入、备份与还原。
//! 接管状态直接从 settings.json 读写，不在内存保留副本；整段接管流程串行执行。
use windows::Win32::Networking::WinInet::{
    PROXY_TYPE_AUTO_PROXY_URL, PROXY_TYPE_DIRECT, PROXY_TYPE_PROXY,
};
use winreg::enums::{HKEY_CURRENT_USER, KEY_READ, KEY_SET_VALUE};
use winreg::RegKey;
use std::sync::Mutex;
use super::{read_state, write_state, StateBlock};

const INTERNET_SETTINGS_KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings";

static PROXY_OP: Mutex<()> = Mutex::new(());

// 只修改 WinINET 的 AutoConfigURL。

fn pac_url() -> String {
    format!("http://127.0.0.1:{}/proxy.pac", crate::base::webui_port())
}

fn internet_settings_key() -> Result<RegKey, String> {
    // 只请求读权限，修改走 InternetSetOption。
    RegKey::predef(HKEY_CURRENT_USER)
        .open_subkey_with_flags(INTERNET_SETTINGS_KEY, KEY_READ)
        .map_err(|e| format!("打开 Internet Settings 失败: {e}"))
}

/// AutoConfigURL 写入失败不算错误。
fn mirror_auto_config_url(value: Option<&str>) {
    let Ok(key) = RegKey::predef(HKEY_CURRENT_USER)
        .open_subkey_with_flags(INTERNET_SETTINGS_KEY, KEY_READ | KEY_SET_VALUE)
    else {
        return;
    };
    match value {
        Some(v) => {
            let _ = key.set_value("AutoConfigURL", &v);
        }
        None => {
            let _ = key.delete_value("AutoConfigURL");
        }
    }
}

fn get_auto_config_url(key: &RegKey) -> String {
    key.get_value::<String, _>("AutoConfigURL")
        .unwrap_or_default()
}

/// 判断 PAC 是否由本程序提供。
fn is_our_pac(cur: &str) -> bool {
    let rest = cur
        .trim()
        .strip_prefix("http://")
        .or_else(|| cur.trim().strip_prefix("https://"));
    let Some((hostport, path)) = rest.and_then(|r| r.split_once('/')) else {
        return false;
    };
    let Some((host, port)) = hostport.rsplit_once(':') else {
        return false; // 必须带端口
    };
    host == "127.0.0.1"
        && !port.is_empty()
        && port.chars().all(|c| c.is_ascii_digit())
        && path == "proxy.pac"
}

/// 判断 PAC 是否需要备份。
fn should_backup_foreign(cur: &str, pac: &str, last_pac: &str) -> bool {
    let cur = cur.trim();
    !cur.is_empty() && cur != pac.trim() && cur != last_pac.trim()
}

/// 判断 PAC 是否为本程序写入。
fn pac_is_ours(x: &str, last_pac: &str) -> bool {
    let last = last_pac.trim();
    if last.is_empty() {
        return is_our_pac(x);
    }
    x.trim() == last
}

/// 广播代理设置变更。
fn refresh_wininet() {
    use windows::Win32::Networking::WinInet::{
        InternetSetOptionW, INTERNET_OPTION_REFRESH, INTERNET_OPTION_SETTINGS_CHANGED,
    };
    unsafe {
        let _ = InternetSetOptionW(None, INTERNET_OPTION_SETTINGS_CHANGED, None, 0);
        let _ = InternetSetOptionW(None, INTERNET_OPTION_REFRESH, None, 0);
    }
}

/// 设置连接级自动代理，失败返回 Win32 错误码。
fn apply_conn_options(flags: u32, pac: Option<&str>) -> Result<(), u32> {
    use windows::core::PWSTR;
    use windows::Win32::Networking::WinInet::{
        InternetSetOptionW, INTERNET_OPTION_PER_CONNECTION_OPTION,
        INTERNET_PER_CONN_AUTOCONFIG_URL, INTERNET_PER_CONN_FLAGS, INTERNET_PER_CONN_OPTIONW,
        INTERNET_PER_CONN_OPTION_LISTW,
    };

    // 字符串在调用期间须有效可写。
    let mut pac_buf: Vec<u16> = pac
        .map(|s| s.encode_utf16().chain(std::iter::once(0)).collect())
        .unwrap_or_default();

    let mut opts: [INTERNET_PER_CONN_OPTIONW; 2] = unsafe { std::mem::zeroed() };
    opts[0].dwOption = INTERNET_PER_CONN_FLAGS;
    opts[0].Value.dwValue = flags;
    let mut n = 1u32;
    if !pac_buf.is_empty() {
        opts[1].dwOption = INTERNET_PER_CONN_AUTOCONFIG_URL;
        opts[1].Value.pszValue = PWSTR(pac_buf.as_mut_ptr());
        n = 2;
    }

    let mut list = INTERNET_PER_CONN_OPTION_LISTW {
        dwSize: std::mem::size_of::<INTERNET_PER_CONN_OPTION_LISTW>() as u32,
        pszConnection: PWSTR::null(),
        dwOptionCount: n,
        dwOptionError: 0,
        pOptions: opts.as_mut_ptr(),
    };
    unsafe {
        match InternetSetOptionW(
            None,
            INTERNET_OPTION_PER_CONNECTION_OPTION,
            Some(&mut list as *mut _ as *const std::ffi::c_void),
            std::mem::size_of::<INTERNET_PER_CONN_OPTION_LISTW>() as u32,
        ) {
            Ok(()) => Ok(()),
            Err(e) => Err(e.code().0 as u32),
        }
    }
}

/// 按开关接管或还原系统代理，只备份用户配置。
pub fn ensure_system_proxy() -> Result<String, String> {
    let _op = crate::base::lock(&PROXY_OP);
    let state = read_state()?;
    let key = internet_settings_key()?;
    let cur = get_auto_config_url(&key);
    let pac = pac_url();
    if state.github_pac {
        let mut next = state.clone();
        // 用 last_pac 识别自身残留。
        if should_backup_foreign(&cur, &pac, &state.last_pac) {
            next.proxy_backup = cur.clone();
        }
        // 不因值相同提前返回。
        apply_conn_options(PROXY_TYPE_DIRECT | PROXY_TYPE_AUTO_PROXY_URL, Some(&pac))
            .map_err(|code| format!("InternetSetOption 失败(Win32 {code})"))?;
        let note = "已接管".to_string();
        // 写入镜像值供自愈与归属判断。
        mirror_auto_config_url(Some(&pac));
        // 回读确认镜像值，未写入时在返回值说明。
        let mirrored = get_auto_config_url(&key).trim() == pac.trim();
        next.last_pac = pac.clone();
        refresh_wininet();
        write_state(&next)?;
        let note = if mirrored {
            note
        } else {
            format!("{note}(注册表镜像值未写入, 关闭时将按连接级还原)")
        };
        return Ok(note);
    }
    clear_if_ours(&key, &cur, &state)?;
    Ok("未开启分流, 已还原".to_string())
}

/// 只还原 last_pac 匹配的系统代理。
pub fn remove_system_proxy() -> String {
    let _op = crate::base::lock(&PROXY_OP);
    let key = match internet_settings_key() {
        Ok(k) => k,
        // 打不开注册表键必须报错。
        Err(e) => return format!("系统代理还原失败: {e}"),
    };
    let state = match read_state() {
        Ok(s) => s,
        Err(e) => return format!("系统代理还原失败: {e}"),
    };
    let cur = get_auto_config_url(&key);
    match clear_if_ours(&key, &cur, &state) {
        Ok(()) => "已还原".to_string(),
        Err(e) => format!("系统代理还原失败(备份已保留): {e}"),
    }
}

/// 仅还原 last_pac 匹配的 PAC，失败保留备份。
fn restore_or_clear(key: &RegKey, state: &StateBlock) -> Result<(), String> {
    let backup = state.proxy_backup.clone();
    let last = state.last_pac.clone();
    let keep_manual = manual_proxy_active(key);
    // 还原除 last_pac 外的备份。
    if !backup.is_empty() && !pac_is_ours(&backup, &last) {
        // 同时还原自动配置标志位。
        let want = PROXY_TYPE_DIRECT | PROXY_TYPE_AUTO_PROXY_URL;
        apply_conn_options(want, Some(&backup))
            .map_err(|code| format!("还原 PAC 失败(Win32 {code})"))?;
        mirror_auto_config_url(Some(&backup));
        // 回读校验，未还原则保留备份并报错。
        let now = get_auto_config_url(key);
        if !now.eq_ignore_ascii_case(backup.trim()) {
            return Err(format!(
                "还原 PAC 未生效(期望 {backup}, 实际 {now:?}), 已保留原配置备份"
            ));
        }
    } else {
        // 无备份时关闭自动配置脚本。
        let flags = if keep_manual {
            PROXY_TYPE_DIRECT | PROXY_TYPE_PROXY
        } else {
            PROXY_TYPE_DIRECT
        };
        apply_conn_options(flags, None)
            .map_err(|code| format!("关闭自动配置失败(Win32 {code})"))?;
        // 删值后回读确认。
        mirror_auto_config_url(None);
        let left = get_auto_config_url(key);
        if !left.trim().is_empty() {
            return Err(format!(
                "关闭 PAC 未生效(注册表仍有 {left:?}), 已保留标记以便重试"
            ));
        }
    }
    let mut next = state.clone();
    next.proxy_backup = String::new();
    next.last_pac = String::new();
    refresh_wininet();
    write_state(&next)?;
    Ok(())
}

/// 判断是否启用手动系统代理。
fn manual_proxy_active(key: &RegKey) -> bool {
    let enabled = key.get_value::<u32, _>("ProxyEnable").unwrap_or(0) != 0;
    let server = key
        .get_value::<String, _>("ProxyServer")
        .unwrap_or_default();
    enabled && !server.trim().is_empty()
}

/// 仅还原上次写入的 PAC。
fn clear_if_ours(key: &RegKey, cur: &str, state: &StateBlock) -> Result<(), String> {
    let last = state.last_pac.clone();
    // last_pac 非空时必须尝试还原。
    if !pac_is_ours(cur, &last) && !is_our_pac(&last) {
        return Ok(());
    }
    restore_or_clear(key, state)
}

pub(super) fn heal_stale_proxy() -> Result<(), String> {
    let _op = crate::base::lock(&PROXY_OP);
    let state = read_state()?;
    // 仅开关开启或有备份时才操作注册表。
    let touched = state.github_pac || !state.proxy_backup.trim().is_empty();
    if !touched {
        return Ok(());
    }
    let Ok(key) = internet_settings_key() else {
        return Ok(());
    };
    let cur = get_auto_config_url(&key);
    if cur.is_empty() || !pac_is_ours(&cur, &state.last_pac) {
        // 非本程序的 PAC 留给 ensure_system_proxy 处理。
        return Ok(());
    }
    let _ = restore_or_clear(&key, &state); // 自愈失败保留备份，下次还能重试
    Ok(())
}

/// 生成分流 PAC，拉黑统计信标。
const PAC_BLOCKED: &[&str] = &["google-analytics.com", "analytics.google.com"];

pub(crate) fn pac_script() -> Result<String, String> {
    let proxy_hosts = crate::resolver::pac_lists();
    let domains = if super::github_pac()? {
        proxy_hosts
    } else {
        Vec::new()
    };
    let proxy = format!("PROXY 127.0.0.1:{}", crate::base::proxy_port());
    let list = domains
        .iter()
        .map(|d| format!("'{d}'"))
        .collect::<Vec<_>>()
        .join(",");
    let block_list = PAC_BLOCKED
        .iter()
        .map(|d| format!("'{d}'"))
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!(
        "// GitPort GitHub 分流 PAC —— 由工作台按开关动态生成, 勿手改\n\
function FindProxyForURL(url, host) {{\n\
  var h = (host + '').toLowerCase();\n\
  var bl = [{block_list}];\n\
  for (var i = 0; i < bl.length; i++) {{\n\
    var d = bl[i];\n\
    if (h === d || (h.length > d.length && h.lastIndexOf('.' + d) === h.length - d.length - 1)) return 'PROXY 127.0.0.1:9';\n\
  }}\n\
  if (fpMatch(h)) return '{proxy}; DIRECT';\n\
  return 'DIRECT';\n\
}}\n\
function fpMatch(h) {{\n\
  var l = [{list}];\n\
  for (var i = 0; i < l.length; i++) {{\n\
    var d = l[i];\n\
    if (h === d) return true;\n\
    if (h.length > d.length && h.lastIndexOf('.' + d) === h.length - d.length - 1) return true;\n\
  }}\n\
  return false;\n\
}}\n"
    ))
}

#[cfg(test)]
#[path = "../tests/settings/sysproxy.rs"]
mod tests;
