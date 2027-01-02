//! 设置持久化与系统代理接管。
//! `settings.json` 不常驻内存：每次读取直接读盘，每次修改当场读改写并原子落盘。

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::base::lock;

pub(crate) mod autostart;
pub(crate) mod sysproxy;

/// 镜像条目：地址、开关与 URL 模板，代码不内置种子表。
#[derive(Serialize, Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct WorkerMirror {
    pub url: String,
    pub on: bool,
    pub template: String,
}

static EXE_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
/// 所有设置写操作共用：锁内完成读盘、改一项、原子写回，防并发覆盖。
static WRITE_LOCK: Mutex<()> = Mutex::new(());

pub fn init_exe_dir(dir: &Path) {
    *lock(&EXE_DIR) = Some(dir.to_path_buf());
}

/// 当前 exe 文件名。
pub fn exe_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.file_name().map(|n| n.to_string_lossy().to_string()))
        .unwrap_or_default()
}

/// exe 所在目录。
pub fn exe_dir() -> PathBuf {
    lock(&EXE_DIR).clone().unwrap_or_else(|| PathBuf::from("."))
}

/// 清洗目录串并规范分隔符。
fn normalize_dir(p: &str) -> String {
    let p = p.trim();
    if p.is_empty() {
        return String::new();
    }
    // components 折叠连续分隔符并保留 UNC 前缀；UNC 共享根会带尾分隔符，按原语义去掉。
    let collapsed = Path::new(&p.replace('/', "\\"))
        .components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .into_owned();
    if collapsed.len() > 3 && collapsed.ends_with('\\') {
        collapsed[..collapsed.len() - 1].to_string()
    } else {
        collapsed
    }
}

/// 界面开关与镜像注册表。
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct ConfigBlock {
    pub(crate) close_to_tray: bool,
    pub(crate) mitm: bool,
    pub(crate) win_rect: [i32; 4],
    /// 下载保存目录。
    pub(crate) download_path: String,
    /// 下载完成后自动收窗。
    pub(crate) download_done_hide_window: bool,
    /// 下载开始时自动弹窗并切页。
    pub(crate) download_open_page: bool,
    /// 镜像注册表。
    pub(crate) worker_mirrors: Vec<WorkerMirror>,
    /// 亮色主题（纸质白）；false=暗色。
    pub(crate) light_theme: bool,
}

/// 系统接管状态。
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct StateBlock {
    #[serde(rename = "githubPAC")]
    pub(crate) github_pac: bool,
    pub(crate) proxy_backup: String,
    pub(crate) last_pac: String, // 最后写入的 PAC URL，用于识别自身残留
}

/// 落盘视图：只含 config 与 state 两块，按固定顺序输出。
#[derive(Default, Serialize, Deserialize)]
struct SettingsDoc {
    #[serde(default)]
    config: ConfigBlock,
    #[serde(default)]
    state: StateBlock,
}

fn settings_path() -> PathBuf {
    exe_dir().join("settings.json")
}

/// 解析一个顶层分区：缺省取默认值，JSON 类型不匹配直接报错。
fn parse_settings_block<T: serde::de::DeserializeOwned + Default>(
    map: &mut serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<T, String> {
    let Some(v) = map.remove(key) else {
        return Ok(T::default());
    };
    serde_json::from_value(v).map_err(|e| format!("区块 {key} 不合法: {e}"))
}

/// 解析整份 settings.json：只认 config 与 state 两块，其他顶层键不读。
fn parse_settings(raw: &str) -> Result<SettingsDoc, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    let mut map = match root {
        serde_json::Value::Object(m) => m,
        _ => return Err("根必须是 JSON 对象".to_string()),
    };
    let config = parse_settings_block(&mut map, "config")?;
    let state = parse_settings_block(&mut map, "state")?;
    Ok(SettingsDoc { config, state })
}

/// 读盘；文件不存在按默认值，存在但解析失败直接报错。
fn read_doc() -> Result<SettingsDoc, String> {
    match std::fs::read_to_string(settings_path()) {
        Ok(raw) => parse_settings(&raw),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(SettingsDoc::default()),
        Err(e) => Err(format!("读取失败: {e}")),
    }
}

fn write_doc(doc: &SettingsDoc) -> Result<(), String> {
    let json = format!(
        "{}\n",
        serde_json::to_string_pretty(doc).map_err(|e| format!("序列化失败: {e}"))?
    );
    let p = settings_path();
    crate::base::write_atomic(&p, json.as_bytes()).map_err(|e| format!("写入失败: {e}"))?;
    // rename 后重收紧文件 ACL。
    let _ = crate::winsec::restrict_to_current_user(&p.to_string_lossy());
    Ok(())
}

/// 改一个配置字段：值相同不写盘，值变化立即原子写回。
fn update_config<T: PartialEq>(
    pick: impl FnOnce(&mut ConfigBlock) -> &mut T,
    val: T,
) -> Result<(), String> {
    let _g = lock(&WRITE_LOCK);
    let mut doc = read_doc()?;
    let slot = pick(&mut doc.config);
    if *slot == val {
        return Ok(());
    }
    *slot = val;
    write_doc(&doc)
}

pub(crate) fn read_state() -> Result<StateBlock, String> {
    Ok(read_doc()?.state)
}

/// 整块替换接管状态：先重读当前文件保留 config 新改动，值没变不写盘。
pub(crate) fn write_state(state: &StateBlock) -> Result<(), String> {
    let _g = lock(&WRITE_LOCK);
    let mut doc = read_doc()?;
    if doc.state == *state {
        return Ok(());
    }
    doc.state = state.clone();
    write_doc(&doc)
}

pub fn github_pac() -> Result<bool, String> {
    Ok(read_doc()?.state.github_pac)
}

pub fn set_github_pac(on: bool) -> Result<(), String> {
    let _g = lock(&WRITE_LOCK);
    let mut doc = read_doc()?;
    if doc.state.github_pac == on {
        return Ok(());
    }
    doc.state.github_pac = on;
    write_doc(&doc)
}

pub fn download_path() -> Result<String, String> {
    Ok(read_doc()?.config.download_path)
}

/// 保存下载目录，入口先清洗路径。
pub fn set_download_path(p: String) -> Result<(), String> {
    update_config(|c| &mut c.download_path, normalize_dir(&p))
}

/// 下载完成后自动收窗。
pub fn download_done_hide_window() -> Result<bool, String> {
    Ok(read_doc()?.config.download_done_hide_window)
}

pub fn set_download_done_hide_window(on: bool) -> Result<(), String> {
    update_config(|c| &mut c.download_done_hide_window, on)
}

/// 下载开始时自动弹窗并切到下载页。
pub fn download_open_page() -> Result<bool, String> {
    Ok(read_doc()?.config.download_open_page)
}

pub fn set_download_open_page(on: bool) -> Result<(), String> {
    update_config(|c| &mut c.download_open_page, on)
}

pub fn close_to_tray() -> Result<bool, String> {
    Ok(read_doc()?.config.close_to_tray)
}

pub fn mitm() -> Result<bool, String> {
    Ok(read_doc()?.config.mitm)
}

pub fn window_rect() -> Result<Option<(i32, i32, i32, i32)>, String> {
    let v = read_doc()?.config.win_rect;
    if v[2] < 400 || v[3] < 300 {
        return Ok(None);
    }
    Ok(Some((v[0], v[1], v[2], v[3])))
}

pub fn set_window_rect(l: i32, t: i32, w: i32, h: i32) -> Result<(), String> {
    update_config(|c| &mut c.win_rect, [l, t, w, h])
}

pub fn set_close_to_tray(on: bool) -> Result<(), String> {
    update_config(|c| &mut c.close_to_tray, on)
}

pub fn set_mitm(on: bool) -> Result<(), String> {
    update_config(|c| &mut c.mitm, on)
}

/// 亮色主题（纸质白）：false=暗色默认。
pub fn light_theme() -> Result<bool, String> {
    Ok(read_doc()?.config.light_theme)
}

pub fn set_light_theme(on: bool) -> Result<(), String> {
    update_config(|c| &mut c.light_theme, on)
}

/// 清洗并校验镜像地址。
fn sanitize_mirror_url(raw: &str) -> Option<String> {
    let u = raw.trim().trim_end_matches('/');
    (u.starts_with("https://") && !u.contains(' ')).then(|| u.to_string())
}

/// 清洗镜像清单，保留模板并去重。
fn normalize_worker_mirrors(list: Vec<WorkerMirror>) -> Result<Vec<WorkerMirror>, String> {
    let mut norm: Vec<WorkerMirror> = Vec::new();
    for w in list {
        if w.url.trim().is_empty() {
            continue;
        }
        // 外层只挡空串。
        let Some(u) = sanitize_mirror_url(&w.url) else {
            return Err(format!("镜像地址项以 https:// 开头且不含空格: {}", w.url));
        };
        if norm.iter().any(|x| x.url == u) {
            continue;
        }
        norm.push(WorkerMirror {
            url: u,
            on: w.on,
            template: w.template,
        });
    }
    Ok(norm)
}

pub fn worker_mirrors() -> Result<Vec<WorkerMirror>, String> {
    Ok(read_doc()?.config.worker_mirrors)
}

/// 更新镜像表：校验去重并落盘，模板不兜底。
pub fn set_worker_mirrors(list: Vec<WorkerMirror>) -> Result<(), String> {
    let norm = normalize_worker_mirrors(list)?;
    update_config(|c| &mut c.worker_mirrors, norm)
}

/// 管理界面设置页一次读完所需字段。
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SettingsView {
    pub autostart: bool,
    pub close_to_tray: bool,
    #[serde(rename = "githubPAC")]
    pub github_pac: bool,
    pub download_path: String,
    pub download_done_hide_window: bool,
    pub download_open_page: bool,
    pub worker_mirrors: Vec<WorkerMirror>,
    /// 亮色主题（纸质白）。
    pub light_theme: bool,
}

pub fn settings_view() -> Result<SettingsView, String> {
    let doc = read_doc()?;
    Ok(SettingsView {
        autostart: autostart::autostart_enabled(),
        close_to_tray: doc.config.close_to_tray,
        github_pac: doc.state.github_pac,
        download_path: doc.config.download_path,
        download_done_hide_window: doc.config.download_done_hide_window,
        download_open_page: doc.config.download_open_page,
        worker_mirrors: doc.config.worker_mirrors,
        light_theme: doc.config.light_theme,
    })
}

#[cfg(test)]
#[path = "../tests/settings/mod.rs"]
mod tests;
