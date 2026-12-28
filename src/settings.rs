//! 自启注册表 / 关窗到托盘 / 分流开关（settings.json 持久化）/ 系统代理 PAC 接管。
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, Once, OnceLock};
use std::time::{Duration, Instant};
use windows::Win32::Networking::WinInet::{
    PROXY_TYPE_AUTO_PROXY_URL, PROXY_TYPE_DIRECT, PROXY_TYPE_PROXY,
};
use winreg::enums::{HKEY_CURRENT_USER, KEY_READ, KEY_SET_VALUE};
use crate::util::lock;
use winreg::RegKey;

const RUN_KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
const RUN_VALUE: &str = "gitport-github";
const INTERNET_SETTINGS_KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings";

/// 域名压缩能力：查表四档取值 + 未知(Any)。Any 不落盘，表示"没测过，全发 br,zstd,gzip,deflate 后观察"。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Encoding {
    Br,
    Zstd,
    Gzip,
    Deflate,
    /// 未知：全发 br,zstd,gzip,deflate，拿到响应后观察记下。
    Any,
}

impl Encoding {
    /// 按标记与客户端解压能力取交集得 accept-encoding；无交集则不写头（上游回明文）；未知（Any）按 br, zstd, gzip, deflate 顺序拼出客户端支持的档位。
    pub fn accept_value(
        self,
        client_br: bool,
        client_zstd: bool,
        client_gzip: bool,
        client_deflate: bool,
    ) -> Option<String> {
        match self {
            Encoding::Br => client_br.then(|| "br".to_string()),
            Encoding::Zstd => client_zstd.then(|| "zstd".to_string()),
            Encoding::Gzip => client_gzip.then(|| "gzip".to_string()),
            Encoding::Deflate => client_deflate.then(|| "deflate".to_string()),
            Encoding::Any => {
                let mut got = Vec::new();
                if client_br {
                    got.push("br");
                }
                if client_zstd {
                    got.push("zstd");
                }
                if client_gzip {
                    got.push("gzip");
                }
                if client_deflate {
                    got.push("deflate");
                }
                (!got.is_empty()).then(|| got.join(", "))
            }
        }
    }
}

/// 自定义镜像：url 反代地址、on 是否进链、template 用法模板（空=前缀拼接）。
/// 初始镜像表只写在发布包 settings.json 的 config.workerMirrors 里，代码不留种子表。
#[derive(Serialize, Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct WorkerMirror {
    pub url: String,
    pub on: bool,
    pub template: String,
    /// 探测失败：标红、不进镜像链，不删条目。
    pub invalid: bool,
}

/// 进程内设置真源，按四分区惰性加载；持守卫期间不得再调任何读设置的函数（同线程锁不可重入）。
static SETTINGS: OnceLock<Mutex<LazySettings>> = OnceLock::new();
static EXE_DIR: OnceLock<PathBuf> = OnceLock::new();

/// 保存互斥：写盘、延迟计时与退出补写共用，防旧快照覆写。
static SAVE_LOCK: Mutex<()> = Mutex::new(());
struct SaveWait {
    pending: bool,
    deadline: Option<Instant>,
}
static SAVE_WAIT: Mutex<SaveWait> = Mutex::new(SaveWait {
    pending: false,
    deadline: None,
});
static SAVE_CV: Condvar = Condvar::new();
static SAVE_WORKER: Once = Once::new();

fn settings() -> std::sync::MutexGuard<'static, LazySettings> {
    SETTINGS
        .get_or_init(|| Mutex::new(LazySettings::default()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

pub fn init_exe_dir(dir: &Path) {
    let _ = EXE_DIR.set(dir.to_path_buf());
}

/// 本进程 exe 文件名，用于判定自启项是否指向自身。
pub fn exe_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.file_name().map(|n| n.to_string_lossy().to_string()))
        .unwrap_or_default()
}

/// exe 所在目录（缓存/配置落盘基准）。
pub fn exe_dir() -> PathBuf {
    EXE_DIR.get().cloned().unwrap_or_else(|| PathBuf::from("."))
}

pub fn github_pac() -> bool {
    settings().state().github_pac
}

pub fn set_github_pac(on: bool) -> Result<(), String> {
    update_state(|s| s.github_pac, |s, v| s.github_pac = v, on)
}

pub fn download_path() -> String {
    settings().config().download_path.clone()
}

/// 保存下载目录（设置页手填后调用），入口先经 normalize_dir 清洗。
pub fn set_download_path(p: String) -> Result<(), String> {
    update_config(
        |c| c.download_path.clone(),
        |c, v| c.download_path = v,
        normalize_dir(&p),
    )
}

/// 目录串清洗：Windows 显示与落盘统一一道工序；`D:////a//b\` → `D:\a\b`。
fn normalize_dir(p: &str) -> String {
    let p = p.trim();
    if p.is_empty() {
        return String::new();
    }
    let unified = p.replace('/', "\\");
    let mut out = String::with_capacity(unified.len());
    for c in unified.chars() {
        // 连续分隔符折叠成一个；开头两个反斜杠放行（UNC \\server）。
        if c == '\\' && out.ends_with('\\') && out.len() > 1 {
            continue;
        }
        out.push(c);
    }
    // 去尾分隔符；`C:\` 这类根除外。
    if out.len() > 3 && out.ends_with('\\') {
        out.pop();
    }
    out
}

/// 浏览器转交的下载完成后自动收窗（缩回托盘）。
pub fn download_done_hide_window() -> bool {
    settings().config().download_done_hide_window
}

pub fn set_download_done_hide_window(on: bool) -> Result<(), String> {
    update_config(
        |c| c.download_done_hide_window,
        |c, v| c.download_done_hide_window = v,
        on,
    )
}

/// 浏览器转交的下载开始时自动弹出窗口并切到下载页。
pub fn download_open_page() -> bool {
    settings().config().download_open_page
}

pub fn set_download_open_page(on: bool) -> Result<(), String> {
    update_config(
        |c| c.download_open_page,
        |c, v| c.download_open_page = v,
        on,
    )
}

// 只动 WinINET 的 AutoConfigURL；ProxyServer/ProxyEnable 永不触碰。

fn pac_url() -> String {
    format!("http://127.0.0.1:{}/proxy.pac", crate::config::webui_port())
}

fn internet_settings_key() -> Result<RegKey, String> {
    // 只开读权限：改代理须走 InternetSetOption，KEY_SET_VALUE 会拒绝访问。
    RegKey::predef(HKEY_CURRENT_USER)
        .open_subkey_with_flags(INTERNET_SETTINGS_KEY, KEY_READ)
        .map_err(|e| format!("打开 Internet Settings 失败: {e}"))
}

/// AutoConfigURL 只是镜像值，写不进去不算错误。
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

/// 是否本程序的 PAC：`127.0.0.1:端口/proxy.pac`，端口无关。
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

/// 需备份的 PAC：非空且非本次/上次所写。
fn should_backup_foreign(cur: &str, pac: &str, last_pac: &str) -> bool {
    let cur = cur.trim();
    !cur.is_empty() && cur != pac.trim() && cur != last_pac.trim()
}

/// PAC 是否自家写入：last_pac 精确比较，空则退回形状判定。
fn pac_is_ours(x: &str, last_pac: &str) -> bool {
    let last = last_pac.trim();
    if last.is_empty() {
        return is_our_pac(x);
    }
    x.trim() == last
}

/// 广播代理设置变更（WinINET 已链上 wininet.dll，无需动态解析）。
fn refresh_wininet() {
    use windows::Win32::Networking::WinInet::{
        InternetSetOptionW, INTERNET_OPTION_REFRESH, INTERNET_OPTION_SETTINGS_CHANGED,
    };
    unsafe {
        let _ = InternetSetOptionW(None, INTERNET_OPTION_SETTINGS_CHANGED, None, 0);
        let _ = InternetSetOptionW(None, INTERNET_OPTION_REFRESH, None, 0);
    }
}

/// 连接级代理配置：须置 PROXY_TYPE_AUTO_PROXY_URL 位，失败返回 Win32 错误码。
fn apply_conn_options(flags: u32, pac: Option<&str>) -> Result<(), u32> {
    use windows::core::PWSTR;
    use windows::Win32::Networking::WinInet::{
        InternetSetOptionW, INTERNET_OPTION_PER_CONNECTION_OPTION,
        INTERNET_PER_CONN_AUTOCONFIG_URL, INTERNET_PER_CONN_FLAGS, INTERNET_PER_CONN_OPTIONW,
        INTERNET_PER_CONN_OPTION_LISTW,
    };

    // 字符串调用期间须有效可写。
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

/// 按开关接管/还原系统代理（幂等），只备份用户配置。
pub fn ensure_system_proxy() -> Result<String, String> {
    let key = internet_settings_key()?;
    let cur = get_auto_config_url(&key);
    let pac = pac_url();
    if github_pac() {
        let before_state = settings().state().clone();
        // 备份判定以 last_pac 认自己的残留，不用 is_our_pac。
        let last = before_state.last_pac.clone();
        if should_backup_foreign(&cur, &pac, &last) {
            settings().state().proxy_backup = cur.clone();
        }
        // 不走 cur == pac 早退：重复设置无副作用。
        apply_conn_options(PROXY_TYPE_DIRECT | PROXY_TYPE_AUTO_PROXY_URL, Some(&pac))
            .map_err(|code| format!("InternetSetOption 失败(Win32 {code})"))?;
        let note = "已接管".to_string();
        // 顺带留镜像值供自愈与归属判断。
        mirror_auto_config_url(Some(&pac));
        // 回读确认镜像值写入；未写入时连接级仍生效，需在返回值说明。
        let mirrored = get_auto_config_url(&key).trim() == pac.trim();
        settings().state().last_pac = pac.clone();
        refresh_wininet();
        let git_note = ensure_git_proxy();
        let changed = {
            let mut g = settings();
            *g.state() != before_state
        };
        if changed {
            schedule_save();
        }
        let note = if mirrored {
            note
        } else {
            format!("{note}(注册表镜像值未写入, 关闭时将按连接级还原)")
        };
        return Ok(format!("{note}; {git_note}"));
    }
    let git_note = remove_git_proxy();
    clear_if_ours(&key, &cur)?;
    Ok(format!("未开启分流, 已还原; {git_note}"))
}

/// 还原系统代理：只还原 last_pac 精确匹配的 PAC，别家不碰。
pub fn remove_system_proxy() -> String {
    let git_note = remove_git_proxy();
    let key = match internet_settings_key() {
        Ok(k) => k,
        // 打不开键须让调用方看见，不得返回正常字符串。
        Err(e) => return format!("{git_note}; 系统代理还原失败: {e}"),
    };
    let cur = get_auto_config_url(&key);
    match clear_if_ours(&key, &cur) {
        Ok(()) => git_note,
        Err(e) => format!("{git_note}; 系统代理还原失败(备份已保留): {e}"),
    }
}

/// 还原只动 last_pac 精确匹配的 PAC；失败保留备份并报错。
fn restore_or_clear(key: &RegKey) -> Result<(), String> {
    let before = settings().state().clone();
    let backup = before.proxy_backup.clone();
    let last = before.last_pac.clone();
    let keep_manual = manual_proxy_active(key);
    // 只排除 last_pac，其余备份一律还原。
    if !backup.is_empty() && !pac_is_ours(&backup, &last) {
        // 原用自动配置脚本时连标志位一起还原。
        let want = PROXY_TYPE_DIRECT | PROXY_TYPE_AUTO_PROXY_URL;
        apply_conn_options(want, Some(&backup))
            .map_err(|code| format!("还原 PAC 失败(Win32 {code})"))?;
        mirror_auto_config_url(Some(&backup));
        // 回读校验：未真还原则保留备份报错，避免丢原配置。
        let now = get_auto_config_url(key);
        if !now.eq_ignore_ascii_case(backup.trim()) {
            return Err(format!(
                "还原 PAC 未生效(期望 {backup}, 实际 {now:?}), 已保留原配置备份"
            ));
        }
    } else {
        // 无备份则关闭自动配置脚本（含标志位）。
        let flags = if keep_manual {
            PROXY_TYPE_DIRECT | PROXY_TYPE_PROXY
        } else {
            PROXY_TYPE_DIRECT
        };
        apply_conn_options(flags, None)
            .map_err(|code| format!("关闭自动配置失败(Win32 {code})"))?;
        // 删值后须回读确认，否则残留会被当成用户配置备份。
        mirror_auto_config_url(None);
        let left = get_auto_config_url(key);
        if !left.trim().is_empty() {
            return Err(format!(
                "关闭 PAC 未生效(注册表仍有 {left:?}), 已保留标记以便重试"
            ));
        }
    }
    let changed = {
        let mut g = settings();
        let st = g.state();
        st.proxy_backup = String::new();
        st.last_pac = String::new();
        *st != before
    };
    refresh_wininet();
    if changed {
        schedule_save();
    }
    Ok(())
}

/// 是否生效的手动代理（ProxyEnable=1 且 ProxyServer 非空）。
fn manual_proxy_active(key: &RegKey) -> bool {
    let enabled = key.get_value::<u32, _>("ProxyEnable").unwrap_or(0) != 0;
    let server = key
        .get_value::<String, _>("ProxyServer")
        .unwrap_or_default();
    enabled && !server.trim().is_empty()
}

/// 仅还原上次写入的 PAC，别家不碰。
fn clear_if_ours(key: &RegKey, cur: &str) -> Result<(), String> {
    let last = settings().state().last_pac.clone();
    // last_pac 非空即曾接管，镜像被拦也要还原，否则留死 PAC。
    if !pac_is_ours(cur, &last) && !is_our_pac(&last) {
        return Ok(());
    }
    restore_or_clear(key)
}

pub fn close_to_tray() -> bool {
    settings().config().close_to_tray
}

pub fn mitm() -> bool {
    settings().config().mitm
}

pub fn window_rect() -> Option<(i32, i32, i32, i32)> {
    let v = settings().config().win_rect;
    if v[2] < 400 || v[3] < 300 {
        return None;
    }
    Some((v[0], v[1], v[2], v[3]))
}

pub fn set_window_rect(l: i32, t: i32, w: i32, h: i32) -> Result<(), String> {
    update_config(|c| c.win_rect, |c, v| c.win_rect = v, [l, t, w, h])
}

/// 分区字段更新：值确实变化时请求延迟落盘。
fn update_block<T: PartialEq, B>(
    block: impl for<'a> Fn(&'a mut LazySettings) -> &'a mut B,
    get: impl Fn(&B) -> T,
    set: impl Fn(&mut B, T),
    val: T,
) -> Result<(), String> {
    {
        let mut g = settings();
        let b = block(&mut g);
        if get(b) == val {
            return Ok(());
        }
        set(b, val);
    }
    schedule_save();
    Ok(())
}

fn update_config<T: PartialEq>(
    get: impl Fn(&ConfigBlock) -> T,
    set: impl Fn(&mut ConfigBlock, T),
    val: T,
) -> Result<(), String> {
    update_block(|g| g.config(), get, set, val)
}

fn update_state<T: PartialEq>(
    get: impl Fn(&StateBlock) -> T,
    set: impl Fn(&mut StateBlock, T),
    val: T,
) -> Result<(), String> {
    update_block(|g| g.state(), get, set, val)
}

pub fn set_close_to_tray(on: bool) -> Result<(), String> {
    update_config(|c| c.close_to_tray, |c, v| c.close_to_tray = v, on)
}

pub fn set_mitm(on: bool) -> Result<(), String> {
    update_config(|c| c.mitm, |c, v| c.mitm = v, on)
}

/// 串发游标表：只保留非空游标；路由表已装载时按路由键序排列并丢弃表外旧键。
#[derive(Clone, Debug, PartialEq, Eq)]
struct LastIpTable(Vec<(String, String)>);

impl LastIpTable {
    fn from_marks(marks: impl IntoIterator<Item = (String, String)>) -> Self {
        let marks: Vec<(String, String)> = marks
            .into_iter()
            .filter(|(_, ip)| !ip.is_empty())
            .collect();
        let keys = crate::robot::route::cursor_keys();
        if keys.is_empty() {
            return LastIpTable(marks);
        }
        let mut pending: HashMap<String, String> = marks.into_iter().collect();
        let rows = keys
            .into_iter()
            .filter_map(|key| pending.remove(&key).map(|ip| (key, ip)))
            .collect();
        LastIpTable(rows)
    }
}

impl Default for LastIpTable {
    fn default() -> Self {
        LastIpTable(Vec::new())
    }
}

impl Serialize for LastIpTable {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let len = self.0.iter().filter(|(_, ip)| !ip.is_empty()).count();
        let mut map = s.serialize_map(Some(len))?;
        for (key, ip) in &self.0 {
            if !ip.is_empty() {
                map.serialize_entry(key, ip)?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for LastIpTable {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::from_marks(HashMap::<String, String>::deserialize(d)?))
    }
}

/// 镜像地址清洗+校验（与界面同校验一处）：trim、去尾斜杠；须 https:// 开头且无空格。
fn sanitize_mirror_url(raw: &str) -> Option<String> {
    let u = raw.trim().trim_end_matches('/');
    (u.starts_with("https://") && !u.contains(' ')).then(|| u.to_string())
}

/// 镜像地址严格校验（读盘不自动清洗）：须 https:// 开头、非空地址、无任何空白、无尾斜杠。
fn valid_mirror_url(url: &str) -> bool {
    url.starts_with("https://")
        && url.len() > "https://".len()
        && !url.ends_with('/')
        && !url.chars().any(char::is_whitespace)
}

/// 界面开关与镜像注册表分区；发布模板里现成提供初值，代码不内置默认模板。
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ConfigBlock {
    close_to_tray: bool,
    mitm: bool,
    win_rect: [i32; 4],
    /// 上次使用的下载保存目录。
    download_path: String,
    /// 浏览器转交的下载完成后自动收窗（缩回托盘，代理不停）；UI 手输不受影响。
    download_done_hide_window: bool,
    /// 浏览器转交的下载开始时自动弹出窗口并切到下载页。
    download_open_page: bool,
    /// 镜像注册表：settings.json 永久记录。
    worker_mirrors: Vec<WorkerMirror>,
}

/// 系统接管状态分区。
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
struct StateBlock {
    #[serde(rename = "githubPAC")]
    github_pac: bool,
    proxy_backup: String,
    /// git 代理原值备份（http\u{1}https 两段），恢复后清空。
    git_proxy_backup: String,
    last_pac: String, // 最后写入的 PAC URL，用于识别自身残留
}

type EncodingTable = HashMap<String, String>;

trait Block: serde::de::DeserializeOwned + Default {
    fn validate(self) -> Result<Self, String> {
        Ok(self)
    }
}

impl Block for ConfigBlock {
    fn validate(self) -> Result<Self, String> {
        for (i, m) in self.worker_mirrors.iter().enumerate() {
            if !valid_mirror_url(&m.url) {
                return Err(format!(
                    "workerMirrors[{i}].url {:?} 不合法（须 https:// 开头、无空白、无尾斜杠）",
                    m.url
                ));
            }
        }
        Ok(self)
    }
}

impl Block for StateBlock {}
impl Block for LastIpTable {}
impl Block for EncodingTable {}

/// 四分区惰性缓存：未访问的区块保留 JSON 原值，直到对应读取函数首次用到才反序列化。
#[derive(Default)]
struct LazySettings {
    raw: Option<serde_json::Map<String, serde_json::Value>>,
    /// 上次读入或写入的配置值，用于判断内存值是否真的变了（不计键序与空白）。
    saved_value: Option<serde_json::Value>,
    config: Option<ConfigBlock>,
    state: Option<StateBlock>,
    last_ip: Option<LastIpTable>,
    encoding_table: Option<EncodingTable>,
}

macro_rules! lazy_block {
    ($name:ident, $field:ident, $key:literal, $ty:ty) => {
        fn $name(&mut self) -> &mut $ty {
            if self.$field.is_none() {
                let raw = self.raw_root().remove($key);
                let val = match raw {
                    Some(v) => match serde_json::from_value::<$ty>(v)
                        .map_err(|e| format!("区块 {} 不合法: {e}", $key))
                        .and_then(|v| Block::validate(v))
                    {
                        Ok(v) => v,
                        Err(e) => {
                            crate::logger::crash(&format!("[设置] {e}, 按空表运行"));
                            Default::default()
                        }
                    },
                    None => Default::default(),
                };
                self.$field = Some(val);
            }
            self.$field.as_mut().unwrap()
        }
    };
}

impl LazySettings {
    fn raw_root(&mut self) -> &mut serde_json::Map<String, serde_json::Value> {
        if self.raw.is_none() {
            let map = match std::fs::read_to_string(settings_path()) {
                Ok(raw) => match serde_json::from_str::<serde_json::Value>(&raw) {
                    Ok(serde_json::Value::Object(m)) => m,
                    Ok(_) => {
                        crate::logger::crash("[设置] settings.json 根必须是 JSON 对象，按空配置运行");
                        Default::default()
                    }
                    Err(e) => {
                        crate::logger::crash(&format!(
                            "[设置] settings.json 不是合法 JSON({e}), 按空配置运行"
                        ));
                        Default::default()
                    }
                },
                Err(e) => {
                    crate::logger::crash(&format!(
                        "[设置] settings.json 读取失败({e}), 按空配置运行"
                    ));
                    Default::default()
                }
            };
            let doc = SettingsDoc {
                config: map.get("config").cloned().unwrap_or_else(empty_obj),
                state: map.get("state").cloned().unwrap_or_else(empty_obj),
                last_ip: map.get("lastIp").cloned().unwrap_or_else(empty_obj),
                encoding_table: map.get("encodingTable").cloned().unwrap_or_else(empty_obj),
            };
            self.saved_value = Some(
                serde_json::to_value(&doc).expect("JSON 序列化不会失败"),
            );
            self.raw = Some(map);
        }
        self.raw.as_mut().unwrap()
    }

    lazy_block!(config, config, "config", ConfigBlock);
    lazy_block!(state, state, "state", StateBlock);
    lazy_block!(last_ip, last_ip, "lastIp", LastIpTable);
    lazy_block!(encoding_table, encoding_table, "encodingTable", EncodingTable);
}

fn settings_path() -> PathBuf {
    exe_dir().join("settings.json")
}

/// 落盘顶视图：四个区块按固定顺序输出，未加载的区块原样带回。
#[derive(Serialize)]
struct SettingsDoc {
    config: serde_json::Value,
    state: serde_json::Value,
    #[serde(rename = "lastIp")]
    last_ip: serde_json::Value,
    #[serde(rename = "encodingTable")]
    encoding_table: serde_json::Value,
}

fn empty_obj() -> serde_json::Value {
    serde_json::Value::Object(Default::default())
}

fn build_doc(g: &mut LazySettings) -> Result<SettingsDoc, String> {
    let raw = g.raw_root().clone();
    let config = match &g.config {
        Some(c) => serde_json::to_value(c).map_err(|e| e.to_string())?,
        None => raw.get("config").cloned().unwrap_or_else(empty_obj),
    };
    let state = match &g.state {
        Some(s) => serde_json::to_value(s).map_err(|e| e.to_string())?,
        None => raw.get("state").cloned().unwrap_or_else(empty_obj),
    };
    let last_ip = match &g.last_ip {
        Some(t) => serde_json::to_value(t).map_err(|e| e.to_string())?,
        None => raw.get("lastIp").cloned().unwrap_or_else(empty_obj),
    };
    let encoding_table = match &g.encoding_table {
        Some(t) => {
            let sorted: std::collections::BTreeMap<&str, &str> =
                t.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            serde_json::to_value(sorted).map_err(|e| e.to_string())?
        }
        None => raw.get("encodingTable").cloned().unwrap_or_else(empty_obj),
    };
    Ok(SettingsDoc {
        config,
        state,
        last_ip,
        encoding_table,
    })
}

/// 启动钩子：只做系统代理/git 残留自愈，不预读整个 settings.json。
pub fn load() {
    heal_stale_proxy();
    // git 残留自愈：启动时清掉故障退出的代理/CA 键。
    if !github_pac() {
        remove_git_proxy();
    }
}

/// 模板排版：四区块空行分隔；短数组与镜像对象单行；游标/压缩记忆每键一行。
fn format_settings(doc: &SettingsDoc) -> String {
    let root = serde_json::to_value(doc).expect("JSON 序列化不会失败");
    let obj = root.as_object().expect("settings 根必须是对象");
    let mut out = String::from("{\n");
    for (i, (key, val)) in obj.iter().enumerate() {
        if i > 0 {
            out.push_str(",\n\n");
        }
        out.push_str("  ");
        out.push_str(&json_text(key));
        out.push_str(": ");
        match val {
            serde_json::Value::Object(m) => format_section_object(m, 2, &mut out),
            _ => out.push_str(&format_inline(val)),
        }
    }
    out.push_str("\n}\n");
    out
}

fn json_text(s: &str) -> String {
    serde_json::to_string(s).expect("JSON 序列化不会失败")
}

fn format_inline(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => serde_json::to_string(v).expect("JSON 序列化不会失败"),
        serde_json::Value::Array(a) => {
            let parts: Vec<String> = a.iter().map(format_inline).collect();
            format!("[{}]", parts.join(", "))
        }
        serde_json::Value::Object(m) => {
            if m.is_empty() {
                return "{}".to_string();
            }
            let parts: Vec<String> = m
                .iter()
                .map(|(k, v)| format!("{}: {}", json_text(k), format_inline(v)))
                .collect();
            format!("{{ {} }}", parts.join(", "))
        }
    }
}

fn format_section_object(
    obj: &serde_json::Map<String, serde_json::Value>,
    indent: usize,
    out: &mut String,
) {
    if obj.is_empty() {
        out.push_str("{}");
        return;
    }
    out.push_str("{\n");
    let pad = " ".repeat(indent + 2);
    for (i, (k, v)) in obj.iter().enumerate() {
        out.push_str(&pad);
        out.push_str(&json_text(k));
        out.push_str(": ");
        format_field_value(v, indent + 2, out);
        if i + 1 < obj.len() {
            out.push(',');
        }
        out.push('\n');
    }
    out.push_str(&" ".repeat(indent));
    out.push('}');
}

fn format_field_value(v: &serde_json::Value, indent: usize, out: &mut String) {
    match v {
        serde_json::Value::Object(m) => format_section_object(m, indent, out),
        serde_json::Value::Array(a) if !a.is_empty() && a.iter().all(|x| x.is_object()) => {
            out.push_str("[\n");
            let pad = " ".repeat(indent + 2);
            for (i, item) in a.iter().enumerate() {
                out.push_str(&pad);
                out.push_str(&format_inline(item));
                if i + 1 < a.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&" ".repeat(indent));
            out.push(']');
        }
        _ => out.push_str(&format_inline(v)),
    }
}

/// 请求保存：每次改动重置 1 秒等待，静置后再按模板落盘。
fn schedule_save() {
    SAVE_WORKER.call_once(|| {
        std::thread::Builder::new()
            .name("settings-save".to_string())
            .spawn(save_worker_loop)
            .expect("设置保存线程创建失败");
    });
    let _guard = lock(&SAVE_LOCK);
    let mut st = lock(&SAVE_WAIT);
    st.pending = true;
    st.deadline = Some(Instant::now() + Duration::from_secs(1));
    SAVE_CV.notify_one();
}

fn save_worker_loop() {
    let mut st = lock(&SAVE_WAIT);
    loop {
        while !st.pending {
            st = SAVE_CV.wait(st).unwrap_or_else(|p| p.into_inner());
        }
        let Some(deadline) = st.deadline else {
            st.pending = false;
            continue;
        };
        let now = Instant::now();
        if now < deadline {
            let (g, _) = SAVE_CV
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|p| p.into_inner());
            st = g;
            continue;
        }
        drop(st);
        let guard = lock(&SAVE_LOCK);
        let mut state = lock(&SAVE_WAIT);
        let ready = state.pending && state.deadline.is_some_and(|d| Instant::now() >= d);
        if !ready {
            drop(state);
            drop(guard);
            st = lock(&SAVE_WAIT);
            continue;
        }
        state.pending = false;
        state.deadline = None;
        drop(state);
        if let Err(e) = save_if_changed_locked() {
            crate::logger::crash(&format!("[设置] settings.json 落盘失败: {e}"));
        }
        drop(guard);
        st = lock(&SAVE_WAIT);
    }
}

/// 退出前把尚未落盘的真实改动立即补写一次。
pub fn flush() {
    let _guard = lock(&SAVE_LOCK);
    {
        let mut st = lock(&SAVE_WAIT);
        st.pending = false;
        st.deadline = None;
    }
    if let Err(e) = save_if_changed_locked() {
        crate::logger::crash(&format!("[设置] settings.json 退出落盘失败: {e}"));
    }
}

/// 调用方已持 SAVE_LOCK；内存配置值与上次读/写一致时不落盘。
fn save_if_changed_locked() -> Result<(), String> {
    // 持设置锁到写完：避免写盘途中又改内存，造成新值提前落盘。
    let mut g = settings();
    let doc = build_doc(&mut g)?;
    let current = serde_json::to_value(&doc).expect("JSON 序列化不会失败");
    if g.saved_value.as_ref() == Some(&current) {
        return Ok(());
    }
    let json = format_settings(&doc);
    let p = settings_path();
    crate::fsx::write_atomic(&p, json.as_bytes()).map_err(|e| e.to_string())?;
    // 每次重收紧：rename 后新文件继承目录 ACL，非旧 DACL。
    let _ = crate::winsec::restrict_to_current_user(&p.to_string_lossy());
    g.saved_value = Some(current);
    Ok(())
}

fn heal_stale_proxy() {
    // 自愈门：开关开着或有备份才碰注册表——关 + 无备份 = 从没摸过系统 PAC。
    let (touched, last) = {
        let mut g = settings();
        let st = g.state();
        (st.github_pac || !st.proxy_backup.trim().is_empty(), st.last_pac.clone())
    };
    if !touched {
        return;
    }
    let Ok(key) = internet_settings_key() else {
        return;
    };
    let cur = get_auto_config_url(&key);
    if cur.is_empty() || !pac_is_ours(&cur, &last) {
        // 干净或别家的 PAC 不碰，留给 ensure_system_proxy。
        return;
    }
    let _ = restore_or_clear(&key); // 自愈失败保留备份，下次还能重试
}

/* ---------- git 全局代理：与 PAC 同款生命周期 ---------- */

/// 写进 git 的代理地址：本地 HTTP CONNECT 入口。
fn git_proxy_url() -> String {
    format!("http://127.0.0.1:{}", crate::config::proxy_port())
}

/// CA 信任键：按 URL 作用域只对 GitHub 系生效，不动全局 sslBackend；键名须全小写（.sslcainfo）。
const GIT_CA_KEYS: &[&str] = &[
    "http.https://github.com/.sslcainfo",
    "http.https://codeload.github.com/.sslcainfo",
    "http.https://raw.githubusercontent.com/.sslcainfo",
    "http.https://objects.githubusercontent.com/.sslcainfo",
    "http.https://release-assets.githubusercontent.com/.sslcainfo",
    "http.https://media.githubusercontent.com/.sslcainfo",
];
const GIT_PROXY_KEYS: &[&str] = &["http.proxy", "https.proxy"];
/// 备份两段的分隔符。
const GIT_BACKUP_SEP: char = '\u{1}';

// git 全局配置直接编辑 ~/.gitconfig，避免 git.exe 子进程崩溃(0xc0000142)；只按行识别 http 段下的白名单键，其余行按原始字节保留。

/// git 全局配置路径：GIT_CONFIG_GLOBAL > HOME > USERPROFILE。
fn git_config_path() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("GIT_CONFIG_GLOBAL") {
        if !p.is_empty() {
            return Some(PathBuf::from(p));
        }
    }
    let home = std::env::var("HOME")
        .ok()
        .filter(|h| !h.is_empty())
        .or_else(|| std::env::var("USERPROFILE").ok())
        .filter(|h| !h.is_empty())?;
    Some(PathBuf::from(home).join(".gitconfig"))
}

/// 值转义：对 \ " 换行 制表 退格转义，其余原样。
fn git_escape_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len() + 8);
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            _ => out.push(c),
        }
    }
    out
}

/// 值反转义；不认识的转义返回 None（该行按原样忽略）。
fn git_unescape(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next()? {
            '\\' => out.push('\\'),
            '"' => out.push('"'),
            'n' => out.push('\n'),
            't' => out.push('\t'),
            'b' => out.push('\u{8}'),
            _ => return None,
        }
    }
    Some(out)
}

/// 只认 `[section]` 与 `[section "subsection"]` 两种段头；section 小写，subsection 原样。
fn git_parse_section(line: &str) -> Option<(String, Option<String>)> {
    let t = line.trim();
    let rest = t.strip_prefix('[')?.trim_start();
    let end = rest.find(|c: char| c.is_whitespace() || c == ']')?;
    if end == 0 {
        return None;
    }
    let section = rest[..end].to_ascii_lowercase();
    let after = rest[end..].trim_start();
    if let Some(q) = after.strip_prefix('"') {
        let mut sub = String::new();
        let mut chars = q.chars();
        let mut closed = false;
        while let Some(c) = chars.next() {
            match c {
                '\\' => match chars.next()? {
                    '\\' => sub.push('\\'),
                    '"' => sub.push('"'),
                    _ => return None,
                },
                '"' => {
                    closed = true;
                    break;
                }
                _ => sub.push(c),
            }
        }
        if !closed {
            return None;
        }
        let tail = chars.as_str().trim_start();
        let tail = tail.strip_prefix(']')?.trim();
        if !tail.is_empty() && !tail.starts_with('#') && !tail.starts_with(';') {
            return None;
        }
        return Some((section, Some(sub)));
    }
    let tail = after.strip_prefix(']')?.trim();
    if !tail.is_empty() && !tail.starts_with('#') && !tail.starts_with(';') {
        return None;
    }
    Some((section, None))
}

/// 解析键行，返回 (小写键名, 反转义值, 原缩进)；注释/空行/坏行返回 None。
fn git_parse_pair(body: &str) -> Option<(String, String, String)> {
    let t = body.trim_start();
    if t.is_empty() || t.starts_with('#') || t.starts_with(';') || t.starts_with('[') {
        return None;
    }
    let indent: String = body.chars().take_while(|c| c.is_whitespace()).collect();
    let key_end = t
        .find(|c: char| c.is_whitespace() || c == '=' || c == '#' || c == ';')
        .unwrap_or(t.len());
    let key = t[..key_end].to_ascii_lowercase();
    if key.is_empty() {
        return None;
    }
    let rest = t[key_end..].trim_start();
    let value = match rest.strip_prefix('=') {
        Some(v) => {
            let v = v.trim_start();
            if let Some(q) = v.strip_prefix('"') {
                let mut escaped = false;
                let mut end = None;
                for (i, c) in q.char_indices() {
                    if escaped {
                        escaped = false;
                        continue;
                    }
                    if c == '\\' {
                        escaped = true;
                        continue;
                    }
                    if c == '"' {
                        end = Some(i);
                        break;
                    }
                }
                let end = end?;
                let tail = q[end + 1..].trim();
                if !tail.is_empty() && !tail.starts_with('#') && !tail.starts_with(';') {
                    return None;
                }
                git_unescape(&q[..end])?
            } else {
                let mut end = v.len();
                let mut prev_space = true;
                let mut escaped = false;
                for (i, c) in v.char_indices() {
                    if escaped {
                        escaped = false;
                        prev_space = false;
                        continue;
                    }
                    if c == '\\' {
                        escaped = true;
                        continue;
                    }
                    if (c == '#' || c == ';') && prev_space {
                        end = i;
                        break;
                    }
                    prev_space = c.is_whitespace();
                }
                git_unescape(v[..end].trim_end())?
            }
        }
        None => String::new(),
    };
    Some((key, value, indent))
}

/// 从字节扫描出所有键值（后出现覆盖前出现）；非 UTF-8 行忽略但不影响其他行。
fn git_scan_pairs(raw: &[u8]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut section: Option<(String, Option<String>)> = None;
    for line in raw.split_inclusive(|&b| b == b'\n') {
        let mut body = line;
        if body.last() == Some(&b'\n') {
            body = &body[..body.len() - 1];
        }
        if body.last() == Some(&b'\r') {
            body = &body[..body.len() - 1];
        }
        let Ok(text) = std::str::from_utf8(body) else {
            continue;
        };
        if let Some(sec) = git_parse_section(text) {
            section = Some(sec);
            continue;
        }
        let Some((sec, sub)) = &section else {
            continue;
        };
        let Some((key, value, _)) = git_parse_pair(text) else {
            continue;
        };
        let name = match sub {
            Some(s) => format!("{sec}.{s}.{key}"),
            None => format!("{sec}.{key}"),
        };
        out.push((name, value));
    }
    out
}

/// 键名拆段：末点后为键名，首点前为段，中间为子节。
fn git_split_key(key: &str) -> Option<(String, Option<String>, String)> {
    let (head, last) = key.rsplit_once('.')?;
    if head.is_empty() || last.is_empty() {
        return None;
    }
    Some(match head.split_once('.') {
        Some((sec, sub)) if !sec.is_empty() && !sub.is_empty() => {
            (sec.to_ascii_lowercase(), Some(sub.to_string()), last.to_ascii_lowercase())
        }
        Some(_) => return None,
        None => (head.to_ascii_lowercase(), None, last.to_ascii_lowercase()),
    })
}

enum GitEdit {
    Set(String),
    Unset,
}

/// 对字节内容应用键编辑：Set 替换最后一次出现（无则放进对应段或文件尾），Unset 删最后出现；其余行原样。
fn git_edit_bytes(
    raw: &[u8],
    target: &(String, Option<String>, String),
    edit: &GitEdit,
) -> (Vec<u8>, bool) {
    let (tsec, tsub, tkey) = target;
    let lines: Vec<&[u8]> = raw.split_inclusive(|&b| b == b'\n').collect();
    let mut section: Option<(String, Option<String>)> = None;
    let mut last_pair: Option<(usize, String, String)> = None; // 行号、值、缩进
    let mut last_section: Option<usize> = None;
    let mut headers: Vec<usize> = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let mut body = *line;
        if body.last() == Some(&b'\n') {
            body = &body[..body.len() - 1];
        }
        if body.last() == Some(&b'\r') {
            body = &body[..body.len() - 1];
        }
        let Ok(text) = std::str::from_utf8(body) else {
            continue;
        };
        if let Some((sec, sub)) = git_parse_section(text) {
            if sec == *tsec && sub.as_deref() == tsub.as_deref() {
                last_section = Some(i);
            }
            section = Some((sec, sub));
            headers.push(i);
            continue;
        }
        let Some((sec, sub)) = &section else {
            continue;
        };
        if sec != tsec || sub.as_deref() != tsub.as_deref() {
            continue;
        }
        let Some((key, value, indent)) = git_parse_pair(text) else {
            continue;
        };
        if key == *tkey {
            last_pair = Some((i, value, indent));
        }
    }
    match edit {
        GitEdit::Set(v) => {
            if let Some((i, value, indent)) = last_pair {
                if value == *v {
                    return (raw.to_vec(), false);
                }
                let mut out = Vec::with_capacity(raw.len() + v.len() + 16);
                for (j, line) in lines.iter().enumerate() {
                    if j == i {
                        out.extend_from_slice(indent.as_bytes());
                        out.extend_from_slice(tkey.as_bytes());
                        out.extend_from_slice(b" = ");
                        out.extend_from_slice(git_escape_value(v).as_bytes());
                        out.push(b'\n');
                    } else {
                        out.extend_from_slice(line);
                    }
                }
                return (out, true);
            }
            let pair_line = format!("\t{tkey} = {}\n", git_escape_value(v));
            let mut out = Vec::with_capacity(raw.len() + pair_line.len() + 64);
            if let Some(si) = last_section {
                // 插在该段最后（下一个段头之前）。
                let next_sec = headers
                    .iter()
                    .copied()
                    .find(|&h| h > si)
                    .unwrap_or(lines.len());
                for (j, line) in lines.iter().enumerate() {
                    if j == next_sec {
                        if !out.is_empty() && !out.ends_with(b"\n") {
                            out.push(b'\n');
                        }
                        out.extend_from_slice(pair_line.as_bytes());
                    }
                    out.extend_from_slice(line);
                }
                if next_sec == lines.len() {
                    if !out.is_empty() && !out.ends_with(b"\n") {
                        out.push(b'\n');
                    }
                    out.extend_from_slice(pair_line.as_bytes());
                }
            } else {
                out.extend_from_slice(raw);
                if !out.is_empty() && !out.ends_with(b"\n") {
                    out.push(b'\n');
                }
                match tsub {
                    Some(s) => out.extend_from_slice(
                        format!("[{tsec} \"{}\"]\n", git_escape_value(s)).as_bytes(),
                    ),
                    None => out.extend_from_slice(format!("[{tsec}]\n").as_bytes()),
                }
                out.extend_from_slice(pair_line.as_bytes());
            }
            (out, true)
        }
        GitEdit::Unset => {
            let Some((i, _, _)) = last_pair else {
                return (raw.to_vec(), false);
            };
            let mut out = Vec::with_capacity(raw.len());
            for (j, line) in lines.iter().enumerate() {
                if j != i {
                    out.extend_from_slice(line);
                }
            }
            (out, true)
        }
    }
}

/// 读单个 git 键；未设置时 None。
fn git_get(map: &HashMap<String, String>, key: &str) -> Option<String> {
    map.get(key).cloned().filter(|v| !v.is_empty())
}

/// 读全局键值 map，文件不存在=空；非 UTF-8 行忽略但不影响其他行。
fn git_map() -> Result<HashMap<String, String>, String> {
    let Some(path) = git_config_path() else {
        return Err("找不到 git 全局配置位置".into());
    };
    let raw = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("读 .gitconfig 失败({e})")),
    };
    let mut m = HashMap::new();
    for (k, v) in git_scan_pairs(&raw) {
        m.insert(k, v);
    }
    Ok(m)
}

/// 写/删一个全局键（替换最后一次出现），改动才落盘；删键不存在不建文件。
fn git_edit_key(key: &str, edit: GitEdit) -> Result<(), String> {
    let Some(path) = git_config_path() else {
        return Err("找不到 git 全局配置位置".into());
    };
    let target = git_split_key(key).ok_or_else(|| format!("键名无法拆段({key})"))?;
    let raw = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("读 .gitconfig 失败({e})")),
    };
    let (out, changed) = git_edit_bytes(&raw, &target, &edit);
    if changed {
        crate::fsx::write_atomic(&path, &out)
            .map_err(|e| format!("写 .gitconfig 失败({e})"))?;
    }
    Ok(())
}

/// 判定键该还原/清掉/不动；当前值是别家的则不动。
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

/// 开关开：备份原值→写入代理与 CA 信任；git 不可用只留说明。
fn ensure_git_proxy() -> String {
    let Ok(map) = git_map() else {
        return "git 不可用, 跳过代理注入".to_string();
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
        settings().state().git_proxy_backup = backups.join(&GIT_BACKUP_SEP.to_string());
    }
    for key in GIT_PROXY_KEYS {
        if let Err(e) = git_edit_key(key, GitEdit::Set(ours.to_string())) {
            errors.push(format!("{key}: {e}"));
        }
    }
    let ca = exe_dir().join("ca.crt");
    if ca.exists() {
        let ca_str = ca.to_string_lossy().to_string();
        for key in GIT_CA_KEYS {
            // 用户自己的 CA 信任不动。
            let cur = git_get(&map, key).unwrap_or_default();
            if cur.is_empty() || cur == ca_str {
                if let Err(e) = git_edit_key(key, GitEdit::Set(ca_str.clone())) {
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

/// 开关关/退出/自愈：只清我们写的值，有备份则还原。
fn remove_git_proxy() -> String {
    let map = match git_map() {
        Ok(m) => m,
        Err(_) => return "git 不可用, 跳过清理".to_string(),
    };
    let ours = git_proxy_url();
    let backups: Vec<String> = settings()
        .state()
        .git_proxy_backup
        .split(GIT_BACKUP_SEP)
        .map(|s| s.to_string())
        .collect();
    let mut touched = false;
    for (i, key) in GIT_PROXY_KEYS.iter().enumerate() {
        let backup = backups.get(i).map(|s| s.as_str()).unwrap_or("");
        match git_key_action(git_get(&map, key).as_deref(), &ours, backup) {
            GitKeyAction::Restore(v) => {
                let _ = git_edit_key(key, GitEdit::Set(v));
                touched = true;
            }
            GitKeyAction::Unset => {
                let _ = git_edit_key(key, GitEdit::Unset);
                touched = true;
            }
            GitKeyAction::Keep => {}
        }
    }
    let ca_str = exe_dir().join("ca.crt").to_string_lossy().to_string();
    for key in GIT_CA_KEYS {
        if git_get(&map, key).as_deref() == Some(ca_str.as_str()) {
            let _ = git_edit_key(key, GitEdit::Unset);
            touched = true;
        }
    }
    let had_backup = !settings().state().git_proxy_backup.is_empty();
    if had_backup {
        settings().state().git_proxy_backup = String::new();
        schedule_save();
    }
    if touched {
        "git 代理已还原".to_string()
    } else {
        "git 代理无残留".to_string()
    }
}

pub fn last_ips() -> Vec<(String, String)> {
    settings().last_ip().0.clone()
}

/// 记录驻留 IP 并同步落盘。
pub fn set_last_ips(marks: Vec<(String, String)>) {
    let next = LastIpTable::from_marks(marks);
    {
        let mut g = settings();
        let st = g.last_ip();
        if st == &next {
            return;
        }
        *st = next;
    }
    schedule_save();
}

pub fn autostart_enabled() -> bool {
    autostart_state()
        .ok()
        .is_some_and(|v| autostart_exe_exists(&v))
}

fn parse_exe_path(cmdline: &str) -> Option<&str> {
    if let Some(rest) = cmdline.strip_prefix('"') {
        if let Some(end) = rest.find('"') {
            Some(&rest[..end])
        } else {
            Some(rest)
        }
    } else {
        cmdline.split([' ', '\t']).next().filter(|p| !p.is_empty())
    }
}

fn autostart_exe_exists(cmdline: &str) -> bool {
    match parse_exe_path(cmdline) {
        Some(p) if !p.is_empty() => Path::new(p).exists(),
        _ => false,
    }
}

/// 读回自启登记的命令行（启动日志用），空串=未登记。
pub fn autostart_state() -> Result<String, String> {
    let key = RegKey::predef(HKEY_CURRENT_USER)
        .open_subkey_with_flags(RUN_KEY, KEY_READ)
        .map_err(|e| format!("打开 Run 键失败: {e}"))?;
    Ok(key.get_value::<String, _>(RUN_VALUE).unwrap_or_default())
}

pub fn set_autostart(on: bool) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let (key, _) = RegKey::predef(HKEY_CURRENT_USER)
        .create_subkey(RUN_KEY)
        .map_err(|e| format!("打开 Run 键失败: {e}"))?;
    if on {
        key.set_value(RUN_VALUE, &format!("\"{}\" -tray", exe.to_string_lossy()))
            .map_err(|e| format!("写入 Run 键失败: {e}"))?;
    } else {
        let _ = key.delete_value(RUN_VALUE);
    }
    Ok(())
}

pub fn worker_mirrors() -> Vec<WorkerMirror> {
    settings().config().worker_mirrors.clone()
}

/// 测试专用整表覆盖（隔离用，只改内存）：生产走 set_worker_mirrors。
#[cfg(test)]
pub fn save_worker_mirrors(list: Vec<WorkerMirror>) {
    let mut g = settings();
    g.config().worker_mirrors = list;
}

/// 整表更新：校验并请求落盘，返回新增地址（调用方触发用法探测）。
pub fn set_worker_mirrors(list: Vec<WorkerMirror>) -> Result<Vec<String>, String> {
    let mut norm: Vec<WorkerMirror> = Vec::new();
    let (added, changed) = {
        let mut g = settings();
        let guard = g.config();
        let old_snapshot = guard.worker_mirrors.clone();
        for w in list {
            if w.url.trim().is_empty() {
                continue;
            }
            // sanitize_mirror_url 自带同一套 trim，外层只挡空串。
            let Some(u) = sanitize_mirror_url(&w.url) else {
                return Err(format!("镜像地址项以 https:// 开头且不含空格: {}", w.url));
            };
            if norm.iter().any(|x| x.url == u) {
                continue;
            }
            // 同 URL 旧条目的模板与探测结论须保留。
            let (old_tpl, old_bad) = old_snapshot
                .iter()
                .find(|x| x.url == u)
                .map(|x| (x.template.clone(), x.invalid))
                .unwrap_or_default();
            norm.push(WorkerMirror {
                url: u,
                on: w.on,
                template: if w.template.is_empty() { old_tpl } else { w.template },
                invalid: w.invalid || old_bad,
            });
        }
        let added: Vec<String> = norm
            .iter()
            .map(|w| w.url.clone())
            .filter(|u| !old_snapshot.iter().any(|o| o.url == *u))
            .collect();
        let changed = guard.worker_mirrors != norm;
        guard.worker_mirrors = norm;
        (added, changed)
    };
    if changed {
        schedule_save();
    }
    Ok(added)
}

/// 写入单条镜像的用法模板（探测命中时调用）并落盘。
pub fn set_mirror_template(url: &str, template: String) {
    update_mirror(url, |w| {
        w.template = template;
        w.invalid = false;
    });
}

/// 探测失败：标红、不进镜像链，不改模板。
pub fn set_mirror_invalid(url: &str, bad: bool) {
    update_mirror(url, |w| w.invalid = bad);
}

fn update_mirror(url: &str, f: impl FnOnce(&mut WorkerMirror)) {
    let u = url.trim().trim_end_matches('/');
    let changed = {
        let mut g = settings();
        // 全程持锁原地改，避免并发保存的条目被整表回退。
        let Some(w) = g.config().worker_mirrors.iter_mut().find(|w| w.url == u) else {
            return;
        };
        let before = w.clone();
        f(w);
        *w != before
    };
    if changed {
        schedule_save();
    }
}

/// Encoding ↔ settings.json 存储串的单份对照表（读/写两侧共用；Any 无码不落盘）。
const ENCODING_CODES: &[(Encoding, &str)] = &[
    (Encoding::Br, "br"),
    (Encoding::Zstd, "zstd"),
    (Encoding::Gzip, "gzip"),
    (Encoding::Deflate, "deflate"),
];

/// 查域名压缩能力："br"/"zstd"/"gzip"/"deflate" 四态；查不到（含旧档遗留 "none"）即"不知道"（Any）。
pub fn encoding_of(host: &str) -> Encoding {
    let h = host.to_ascii_lowercase();
    match settings().encoding_table().get(&h).map(|s| s.as_str()) {
        Some(code) => ENCODING_CODES
            .iter()
            .find(|(_, s)| *s == code)
            .map(|(e, _)| *e)
            .unwrap_or(Encoding::Any),
        None => Encoding::Any,
    }
}

fn record_in(table: &mut EncodingTable, host: &str, enc: Encoding) -> bool {
    // Any 无对照码（"不知道"不落盘），写侧不记。
    let Some((_, value)) = ENCODING_CODES.iter().find(|(e, _)| *e == enc) else {
        return false;
    };
    let h = host.to_ascii_lowercase();
    // 已有结论（含用户手填）不覆盖——既去重又防覆盖。
    if table.contains_key(&h) {
        return false;
    }
    table.insert(h, value.to_string());
    true
}

/// 仅改内存表、不落盘：仅在"不知道"时写，去重、不覆盖已有值。返回是否新记。
fn record_encoding(host: &str, enc: Encoding) -> bool {
    let mut g = settings();
    record_in(g.encoding_table(), host, enc)
}

/// 观察记表：内存写入后请求延迟落盘。返回是否真的记了新值（供日志）。
pub fn note_encoding(host: &str, enc: Encoding) -> bool {
    if !record_encoding(host, enc) {
        return false;
    }
    schedule_save();
    true
}

/// 测试专用：只改内存不落盘（避免测试写真实 settings.json）。
#[cfg(test)]
pub fn note_encoding_in_memory(host: &str, enc: Encoding) -> bool {
    let mut g = settings();
    let table = g.encoding_table.get_or_insert_with(Default::default);
    record_in(table, host, enc)
}

/// 测试专用：清空压缩能力表（隔离用，不落盘）。
#[cfg(test)]
pub fn clear_encoding_table() {
    settings().encoding_table = Some(EncodingTable::default());
}

/// 测试专用：写一条压缩能力（隔离用，不落盘）。
#[cfg(test)]
pub fn set_encoding_for_test(host: &str, value: &str) {
    let mut g = settings();
    let table = g.encoding_table.get_or_insert_with(Default::default);
    table.insert(host.to_ascii_lowercase(), value.to_string());
}

#[cfg(test)]
#[path = "tests/settings.rs"]
mod tests;
