//! 设置持久化、系统代理接管与 git 代理配置管理。
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, Once, OnceLock};
use std::time::{Duration, Instant};
use crate::base::lock;

pub(crate) mod autostart;
pub(crate) mod git;
pub(crate) mod sysproxy;

/// 域名压缩能力，Any 表示未知且不落盘。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Encoding {
    Br,
    Zstd,
    Gzip,
    Deflate,
    /// 未知：全发常见编码并观察结果。
    Any,
}

impl Encoding {
    /// 枚举对应的配置码；Any 无码。
    pub fn code(self) -> Option<&'static str> {
        match self {
            Encoding::Br => Some("br"),
            Encoding::Zstd => Some("zstd"),
            Encoding::Gzip => Some("gzip"),
            Encoding::Deflate => Some("deflate"),
            Encoding::Any => None,
        }
    }

    /// 配置码精确转枚举，未知返回 Any。
    pub fn from_code(code: &str) -> Encoding {
        match code {
            "br" => Encoding::Br,
            "zstd" => Encoding::Zstd,
            "gzip" => Encoding::Gzip,
            "deflate" => Encoding::Deflate,
            _ => Encoding::Any,
        }
    }

    /// 按标记与客户端能力取交集生成 accept-encoding。
    pub fn accept_value(
        self,
        client_br: bool,
        client_zstd: bool,
        client_gzip: bool,
        client_deflate: bool,
    ) -> Option<String> {
        let caps = [
            (Encoding::Br, client_br),
            (Encoding::Zstd, client_zstd),
            (Encoding::Gzip, client_gzip),
            (Encoding::Deflate, client_deflate),
        ];
        if self == Encoding::Any {
            let got: Vec<&str> = caps
                .iter()
                .filter(|(_, ok)| *ok)
                .filter_map(|(e, _)| e.code())
                .collect();
            return (!got.is_empty()).then(|| got.join(", "));
        }
        caps.iter()
            .find(|(e, ok)| *e == self && *ok)
            .and_then(|(e, _)| e.code())
            .map(str::to_string)
    }
}

/// 镜像条目：地址、开关与 URL 模板，代码不内置种子表。
#[derive(Serialize, Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct WorkerMirror {
    pub url: String,
    pub on: bool,
    pub template: String,
}

/// 进程内设置真源，启动时整份解析装载，四分区常驻内存；持锁时勿重入读取。
static SETTINGS: OnceLock<Mutex<SettingsState>> = OnceLock::new();
static EXE_DIR: OnceLock<PathBuf> = OnceLock::new();

/// 保存互斥锁，防旧快照覆写。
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

fn settings() -> std::sync::MutexGuard<'static, SettingsState> {
    SETTINGS
        .get_or_init(|| Mutex::new(SettingsState::default()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

pub fn init_exe_dir(dir: &Path) {
    let _ = EXE_DIR.set(dir.to_path_buf());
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
    EXE_DIR.get().cloned().unwrap_or_else(|| PathBuf::from("."))
}

pub fn github_pac() -> bool {
    settings().state.github_pac
}

pub fn set_github_pac(on: bool) -> Result<(), String> {
    update_block(|g| &mut g.state, |s| s.github_pac, |s, v| s.github_pac = v, on)
}

pub fn download_path() -> String {
    settings().config.download_path.clone()
}

/// 保存下载目录，入口先清洗路径。
pub fn set_download_path(p: String) -> Result<(), String> {
    update_config(
        |c| c.download_path.clone(),
        |c, v| c.download_path = v,
        normalize_dir(&p),
    )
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

/// 下载完成后自动收窗。
pub fn download_done_hide_window() -> bool {
    settings().config.download_done_hide_window
}

pub fn set_download_done_hide_window(on: bool) -> Result<(), String> {
    update_config(
        |c| c.download_done_hide_window,
        |c, v| c.download_done_hide_window = v,
        on,
    )
}

/// 下载开始时自动弹窗并切到下载页。
pub fn download_open_page() -> bool {
    settings().config.download_open_page
}

pub fn set_download_open_page(on: bool) -> Result<(), String> {
    update_config(
        |c| c.download_open_page,
        |c, v| c.download_open_page = v,
        on,
    )
}

pub fn close_to_tray() -> bool {
    settings().config.close_to_tray
}

pub fn mitm() -> bool {
    settings().config.mitm
}

pub fn window_rect() -> Option<(i32, i32, i32, i32)> {
    let v = settings().config.win_rect;
    if v[2] < 400 || v[3] < 300 {
        return None;
    }
    Some((v[0], v[1], v[2], v[3]))
}

pub fn set_window_rect(l: i32, t: i32, w: i32, h: i32) -> Result<(), String> {
    update_config(|c| c.win_rect, |c, v| c.win_rect = v, [l, t, w, h])
}

/// 更新分区字段，变化时延迟落盘。
fn update_block<T: PartialEq, B>(
    block: impl for<'a> Fn(&'a mut SettingsState) -> &'a mut B,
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
    update_block(|g| &mut g.config, get, set, val)
}

pub fn set_close_to_tray(on: bool) -> Result<(), String> {
    update_config(|c| c.close_to_tray, |c, v| c.close_to_tray = v, on)
}

pub fn set_mitm(on: bool) -> Result<(), String> {
    update_config(|c| c.mitm, |c, v| c.mitm = v, on)
}

/// git 加速独立开关。
pub fn git_accel() -> bool {
    settings().config.git_accel
}

pub fn set_git_accel(on: bool) -> Result<(), String> {
    update_config(|c| c.git_accel, |c, v| c.git_accel = v, on)
}

/// 亮色主题（纸质白）：false=暗色默认。
pub fn light_theme() -> bool {
    settings().config.light_theme
}

pub fn set_light_theme(on: bool) -> Result<(), String> {
    update_config(|c| c.light_theme, |c, v| c.light_theme = v, on)
}

/// 串发游标表，丢弃空值、表外旧键并按路由键排序。
#[derive(Clone, Default, Debug, PartialEq, Eq)]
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

impl Serialize for LastIpTable {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_map(
            self.0
                .iter()
                .filter(|(_, ip)| !ip.is_empty())
                .map(|(k, v)| (k, v)),
        )
    }
}

impl<'de> Deserialize<'de> for LastIpTable {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::from_marks(HashMap::<String, String>::deserialize(d)?))
    }
}

/// 清洗并校验镜像地址。
fn sanitize_mirror_url(raw: &str) -> Option<String> {
    let u = raw.trim().trim_end_matches('/');
    (u.starts_with("https://") && !u.contains(' ')).then(|| u.to_string())
}

/// 界面开关与镜像注册表。
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ConfigBlock {
    close_to_tray: bool,
    mitm: bool,
    win_rect: [i32; 4],
    /// 下载保存目录。
    download_path: String,
    /// 下载完成后自动收窗。
    download_done_hide_window: bool,
    /// 下载开始时自动弹窗并切页。
    download_open_page: bool,
    /// 镜像注册表。
    worker_mirrors: Vec<WorkerMirror>,
    /// git 加速独立开关:开=注入 git 代理与 CA,关=还原。
    git_accel: bool,
    /// 亮色主题（纸质白）；false=暗色。
    light_theme: bool,
}

/// 系统接管状态。
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
struct StateBlock {
    #[serde(rename = "githubPAC")]
    github_pac: bool,
    proxy_backup: String,
    /// git 代理原值备份。
    git_proxy_backup: String,
    last_pac: String, // 最后写入的 PAC URL，用于识别自身残留
}

type EncodingTable = HashMap<String, String>;

/// 四分区常驻内存，启动时由 parse_settings 反序列化后装载。
#[derive(Default)]
struct SettingsState {
    saved_value: Option<serde_json::Value>,
    config: ConfigBlock,
    state: StateBlock,
    last_ip: LastIpTable,
    encoding_table: EncodingTable,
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

/// 解析整份 settings.json：四分区反序列化成功才返回。
fn parse_settings(raw: &str) -> Result<SettingsState, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    let mut map = match root {
        serde_json::Value::Object(m) => m,
        _ => return Err("根必须是 JSON 对象".to_string()),
    };
    let config = parse_settings_block(&mut map, "config")?;
    let state = parse_settings_block(&mut map, "state")?;
    let last_ip = parse_settings_block(&mut map, "lastIp")?;
    let encoding_table = parse_settings_block(&mut map, "encodingTable")?;
    Ok(SettingsState {
        saved_value: None,
        config,
        state,
        last_ip,
        encoding_table,
    })
}

fn settings_path() -> PathBuf {
    exe_dir().join("settings.json")
}

/// 落盘视图：四区块按固定顺序输出。
#[derive(Serialize)]
struct SettingsDoc {
    config: serde_json::Value,
    state: serde_json::Value,
    #[serde(rename = "lastIp")]
    last_ip: serde_json::Value,
    #[serde(rename = "encodingTable")]
    encoding_table: serde_json::Value,
}

#[cfg(test)]
fn empty_obj() -> serde_json::Value {
    serde_json::Value::Object(Default::default())
}

fn build_doc(g: &SettingsState) -> SettingsDoc {
    let sorted: std::collections::BTreeMap<&str, &str> = g
        .encoding_table
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    SettingsDoc {
        config: serde_json::to_value(&g.config).expect("JSON 序列化不会失败"),
        state: serde_json::to_value(&g.state).expect("JSON 序列化不会失败"),
        last_ip: serde_json::to_value(&g.last_ip).expect("JSON 序列化不会失败"),
        encoding_table: serde_json::to_value(sorted).expect("JSON 序列化不会失败"),
    }
}

/// 启动读取：整份解析四分区，JSON 语法或字段类型错误返回错误且不装载。
pub fn load() -> Result<(), String> {
    let raw = std::fs::read_to_string(settings_path()).map_err(|e| format!("读取失败: {e}"))?;
    let mut parsed = parse_settings(&raw)?;
    parsed.saved_value = Some(
        serde_json::to_value(build_doc(&parsed)).expect("JSON 序列化不会失败"),
    );
    *settings() = parsed;
    Ok(())
}

/// 启动钩子：配置校验通过后自愈系统代理与 git 残留。
pub fn heal_on_start() {
    sysproxy::heal_stale_proxy();
    // 清理故障退出残留的 git 代理与 CA 键。
    if !git_accel() {
        git::remove_git_proxy();
    }
}

/// 按固定缩进排版 settings.json 输出文本。
fn render_settings(doc: &SettingsDoc) -> String {
    format!(
        "{}\n",
        serde_json::to_string_pretty(doc).expect("JSON 序列化不会失败")
    )
}

/// 请求保存：防抖 1 秒后落盘。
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

/// 退出前补写未落盘改动。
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

/// 调用方须持保存锁，配置无变化时跳过写盘。
fn save_if_changed_locked() -> Result<(), String> {
    // 持设置锁直到写完，避免旧快照覆盖新值。
    let mut g = settings();
    let doc = build_doc(&g);
    let current = serde_json::to_value(&doc).expect("JSON 序列化不会失败");
    if g.saved_value.as_ref() == Some(&current) {
        return Ok(());
    }
    let json = render_settings(&doc);
    let p = settings_path();
    crate::base::write_atomic(&p, json.as_bytes()).map_err(|e| e.to_string())?;
    // rename 后重收紧文件 ACL。
    let _ = crate::winsec::restrict_to_current_user(&p.to_string_lossy());
    g.saved_value = Some(current);
    Ok(())
}

pub fn last_ips() -> Vec<(String, String)> {
    settings().last_ip.0.clone()
}

/// 记录驻留 IP 并落盘。
pub fn set_last_ips(marks: Vec<(String, String)>) {
    let next = LastIpTable::from_marks(marks);
    {
        let mut g = settings();
        let st = &mut g.last_ip;
        if st == &next {
            return;
        }
        *st = next;
    }
    schedule_save();
}

pub fn worker_mirrors() -> Vec<WorkerMirror> {
    settings().config.worker_mirrors.clone()
}

/// 测试专用：整表覆盖镜像，仅改内存。
#[cfg(test)]
pub fn save_worker_mirrors(list: Vec<WorkerMirror>) {
    let mut g = settings();
    g.config.worker_mirrors = list;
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

/// 更新镜像表：校验去重并落盘，模板不兜底。
pub fn set_worker_mirrors(list: Vec<WorkerMirror>) -> Result<(), String> {
    let norm = normalize_worker_mirrors(list)?;
    let changed = {
        let mut g = settings();
        let guard = &mut g.config;
        if guard.worker_mirrors != norm {
            guard.worker_mirrors = norm;
            true
        } else {
            false
        }
    };
    if changed {
        schedule_save();
    }
    Ok(())
}

/// 查询域名压缩能力，未知返回 Any。
pub fn encoding_of(host: &str) -> Encoding {
    let h = host.to_ascii_lowercase();
    match settings().encoding_table.get(&h).map(|s| s.as_str()) {
        Some(code) => Encoding::from_code(code),
        None => Encoding::Any,
    }
}

fn record_in(table: &mut EncodingTable, host: &str, enc: Encoding) -> bool {
    // Any 不写盘。
    let Some(value) = enc.code() else {
        return false;
    };
    let h = host.to_ascii_lowercase();
    // 已有结论不覆盖。
    if table.contains_key(&h) {
        return false;
    }
    table.insert(h, value.to_string());
    true
}

/// 仅内存写入未知域名的压缩能力。
fn record_encoding(host: &str, enc: Encoding) -> bool {
    let mut g = settings();
    record_in(&mut g.encoding_table, host, enc)
}

/// 记录观察到的压缩能力并请求落盘。
pub fn note_encoding(host: &str, enc: Encoding) -> bool {
    if !record_encoding(host, enc) {
        return false;
    }
    schedule_save();
    true
}

/// 测试专用：只改内存不写盘。
#[cfg(test)]
pub fn note_encoding_in_memory(host: &str, enc: Encoding) -> bool {
    let mut g = settings();
    record_in(&mut g.encoding_table, host, enc)
}

/// 测试专用：清空压缩能力表。
#[cfg(test)]
pub fn clear_encoding_table() {
    settings().encoding_table = EncodingTable::default();
}

/// 测试专用：写入一条压缩能力。
#[cfg(test)]
pub fn set_encoding_for_test(host: &str, value: &str) {
    let mut g = settings();
    g.encoding_table
        .insert(host.to_ascii_lowercase(), value.to_string());
}

#[cfg(test)]
#[path = "../tests/settings/mod.rs"]
mod tests;
