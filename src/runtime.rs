//! 运行态缓存：`.cache/cursors.json` 装串发游标，`.cache/encoding.json` 装域名压缩能力。
//! 两张表启动装进内存常驻；改动只更新内存并标记待写，静置 1 秒后一次写盘，退出时补写。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, Once};
use std::time::{Duration, Instant};

use crate::base::lock;
use crate::server::encoding::Encoding;
use crate::resolver::RouteInfo;

/// 一条游标：IP 与可选的 ECH 铺域名。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CursorEntry {
    pub(crate) ip: String,
    pub(crate) ech: Option<String>,
}

#[derive(Debug)]
struct RuntimeState {
    cursors: HashMap<String, CursorEntry>,
    encoding: HashMap<String, String>,
}

impl Default for RuntimeState {
    fn default() -> Self {
        Self {
            cursors: HashMap::new(),
            encoding: HashMap::new(),
        }
    }
}

/// 运行态缓存，启动装载一次后常驻内存。
static STATE: Mutex<Option<RuntimeState>> = Mutex::new(None);
/// 数据目录（程序目录），缓存文件位于其下 `.cache`。
static DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

/// 待写盘状态：与写盘共用同一把锁，写盘持锁即与退出补写串行，防旧快照覆写。
struct SaveWait {
    dirty_cursors: bool,
    dirty_encoding: bool,
    deadline: Option<Instant>,
}
static SAVE_WAIT: Mutex<SaveWait> = Mutex::new(SaveWait {
    dirty_cursors: false,
    dirty_encoding: false,
    deadline: None,
});
static SAVE_CV: Condvar = Condvar::new();
static SAVE_WORKER: Once = Once::new();
const SAVE_IDLE: Duration = Duration::from_secs(1);

fn cache_dir(dir: &Path) -> PathBuf {
    dir.join(".cache")
}

fn cursors_path(dir: &Path) -> PathBuf {
    cache_dir(dir).join("cursors.json")
}

fn encoding_path(dir: &Path) -> PathBuf {
    cache_dir(dir).join("encoding.json")
}

#[cfg(test)]
fn state_mut<'a>(g: &'a mut std::sync::MutexGuard<'_, Option<RuntimeState>>) -> &'a mut RuntimeState {
    g.get_or_insert_with(RuntimeState::default)
}

/// 编码一条游标值：有 ECH 写 `IP|ech:铺域名`，否则纯 IP。
fn encode_entry(entry: &CursorEntry) -> String {
    match entry.ech.as_deref() {
        Some(name) if !name.is_empty() => format!("{}|ech:{}", entry.ip, name),
        _ => entry.ip.clone(),
    }
}

/// 解析一条游标值，空或非法返回 None。
pub(crate) fn parse_entry(raw: &str) -> Option<CursorEntry> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let (ip, ech) = match raw.split_once("|ech:") {
        Some((ip, name)) => {
            let name = name.trim();
            let ech = if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            };
            (ip.trim(), ech)
        }
        None => (raw, None),
    };
    if ip.is_empty() {
        return None;
    }
    Some(CursorEntry {
        ip: ip.to_string(),
        ech,
    })
}

/// 解析游标表：根必须是 JSON 对象，值必须是字符串。
fn parse_cursor_file(raw: &str) -> Result<HashMap<String, CursorEntry>, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    let obj = root
        .as_object()
        .ok_or_else(|| "根必须是 JSON 对象".to_string())?;
    let mut out = HashMap::new();
    for (key, val) in obj {
        let value = val
            .as_str()
            .ok_or_else(|| format!("游标值类型不合法({key}): 必须是字符串"))?;
        if key.is_empty() {
            continue;
        }
        if let Some(entry) = parse_entry(value) {
            out.insert(key.clone(), entry);
        }
    }
    Ok(out)
}

/// 解析压缩表：根必须是 JSON 对象，值必须是字符串。
fn parse_encoding_file(raw: &str) -> Result<HashMap<String, String>, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    let obj = root
        .as_object()
        .ok_or_else(|| "根必须是 JSON 对象".to_string())?;
    let mut out = HashMap::new();
    for (key, val) in obj {
        let value = val
            .as_str()
            .ok_or_else(|| format!("压缩值类型不合法({key}): 必须是字符串"))?;
        if !key.is_empty() {
            out.insert(key.to_ascii_lowercase(), value.to_string());
        }
    }
    Ok(out)
}

/// 按可记游标的串发路由键过滤并排序；路由表未装载时保留全部空值外条目。
fn canonicalize(
    map: HashMap<String, CursorEntry>,
    keys: &[String],
) -> Vec<(String, CursorEntry)> {
    if keys.is_empty() {
        let mut rows: Vec<(String, CursorEntry)> = map
            .into_iter()
            .filter(|(k, e)| !k.is_empty() && !e.ip.is_empty())
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        return rows;
    }
    keys.iter()
        .filter_map(|key| {
            map.get(key)
                .filter(|e| !e.ip.is_empty())
                .map(|e| (key.clone(), e.clone()))
        })
        .collect()
}

fn render_object(rows: &[(String, String)]) -> String {
    if rows.is_empty() {
        return "{}\n".to_string();
    }
    let mut out = String::from("{\n");
    for (i, (k, v)) in rows.iter().enumerate() {
        if i > 0 {
            out.push_str(",\n");
        }
        let ks = serde_json::to_string(k).expect("JSON 序列化不会失败");
        let vs = serde_json::to_string(v).expect("JSON 序列化不会失败");
        out.push_str(&format!("  {ks}: {vs}"));
    }
    out.push_str("\n}\n");
    out
}

fn render_cursors(st: &RuntimeState) -> String {
    let keys = crate::resolver::cursor_keys();
    let rows: Vec<(String, String)> = canonicalize(st.cursors.clone(), &keys)
        .into_iter()
        .map(|(k, e)| (k, encode_entry(&e)))
        .collect();
    render_object(&rows)
}

fn render_encoding(st: &RuntimeState) -> String {
    let mut rows: Vec<(String, String)> = st
        .encoding
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    render_object(&rows)
}

fn write_cache_file(dir: &Path, path: &Path, data: &str, name: &str) {
    if let Err(e) = std::fs::create_dir_all(cache_dir(dir)) {
        crate::logger::crash(&format!("[运行缓存] 建目录失败: {e}"));
        return;
    }
    if let Err(e) = crate::base::write_atomic(path, data.as_bytes()) {
        crate::logger::crash(&format!("[运行缓存] {name} 写盘失败: {e}"));
    }
}

/// 写盘：调用方须持有保存锁；只写标记为脏的表，持表锁写完防旧快照覆写。
fn flush_dirty(cursors: bool, encoding: bool) {
    if !cursors && !encoding {
        return;
    }
    let Some(dir) = lock(&DIR).clone() else {
        return;
    };
    let g = lock(&STATE);
    let Some(st) = g.as_ref() else {
        return;
    };
    if cursors {
        let data = render_cursors(st);
        write_cache_file(&dir, &cursors_path(&dir), &data, "cursors.json");
    }
    if encoding {
        let data = render_encoding(st);
        write_cache_file(&dir, &encoding_path(&dir), &data, "encoding.json");
    }
}

/// 请求写盘：改动只标记待写，静置 1 秒无新改动后一次写出。
fn schedule_save(cursors: bool, encoding: bool) {
    SAVE_WORKER.call_once(|| {
        std::thread::Builder::new()
            .name("runtime-save".to_string())
            .spawn(save_worker_loop)
            .expect("运行缓存写盘线程创建失败");
    });
    let mut st = lock(&SAVE_WAIT);
    st.dirty_cursors |= cursors;
    st.dirty_encoding |= encoding;
    st.deadline = Some(Instant::now() + SAVE_IDLE);
    SAVE_CV.notify_one();
}

fn save_worker_loop() {
    let mut st = lock(&SAVE_WAIT);
    loop {
        // 等「有改动且静置满 1 秒」；期间新请求推迟 deadline，合批落盘。
        while !(st.dirty_cursors || st.dirty_encoding)
            || st.deadline.is_some_and(|d| Instant::now() < d)
        {
            if !(st.dirty_cursors || st.dirty_encoding) {
                st = SAVE_CV.wait(st).unwrap_or_else(|p| p.into_inner());
            } else {
                let left = st
                    .deadline
                    .map(|d| d.saturating_duration_since(Instant::now()))
                    .unwrap_or(Duration::ZERO);
                st = SAVE_CV
                    .wait_timeout(st, left)
                    .unwrap_or_else(|p| p.into_inner())
                    .0;
            }
        }
        let cursors = st.dirty_cursors;
        let encoding = st.dirty_encoding;
        st.dirty_cursors = false;
        st.dirty_encoding = false;
        st.deadline = None;
        flush_dirty(cursors, encoding);
    }
}

/// 退出前补写未落盘改动。
pub fn flush() {
    let mut st = lock(&SAVE_WAIT);
    let cursors = st.dirty_cursors;
    let encoding = st.dirty_encoding;
    st.dirty_cursors = false;
    st.dirty_encoding = false;
    st.deadline = None;
    flush_dirty(cursors, encoding);
}

/// 启动时装载运行缓存；两个文件各自不存在则对应表空着，不先写空文件。
pub fn init(data_dir: &Path) -> Result<(), String> {
    let mut save = lock(&SAVE_WAIT);
    save.dirty_cursors = false;
    save.dirty_encoding = false;
    save.deadline = None;
    SAVE_CV.notify_one();
    *lock(&DIR) = Some(data_dir.to_path_buf());
    let mut st = RuntimeState::default();
    let cp = cursors_path(data_dir);
    if cp.exists() {
        let raw = std::fs::read_to_string(&cp)
            .map_err(|e| format!(".cache\\cursors.json 读取失败({e})"))?;
        st.cursors = parse_cursor_file(&raw).map_err(|e| format!(".cache\\cursors.json: {e}"))?;
    }
    let ep = encoding_path(data_dir);
    if ep.exists() {
        let raw = std::fs::read_to_string(&ep)
            .map_err(|e| format!(".cache\\encoding.json 读取失败({e})"))?;
        st.encoding =
            parse_encoding_file(&raw).map_err(|e| format!(".cache\\encoding.json: {e}"))?;
    }
    let keys = crate::resolver::cursor_keys();
    let rows = canonicalize(st.cursors, &keys);
    st.cursors = rows.into_iter().collect();
    *lock(&STATE) = Some(st);
    Ok(())
}

/// 回写游标（供请求成功后的回执）：内容域不处理；空 IP 删键。
/// 已有游标 IP 相同则原样保留（含 ECH 记录）不落盘。
pub fn cursor_note(route: &RouteInfo, ip: &str) {
    if route.content {
        return;
    }
    if ip.is_empty() {
        cursor_clear_key(&route.key);
        return;
    }
    {
        let g = lock(&STATE);
        let existing = g.as_ref().and_then(|st| st.cursors.get(&route.key));
        if existing.is_some_and(|e| e.ip == ip) {
            return;
        }
    }
    let ech = crate::resolver::ech_in_route(&route.key, ip);
    cursor_commit(&route.key, &CursorEntry { ip: ip.to_string(), ech });
}

/// 读取串发游标。
pub(crate) fn cursor_for(route_key: &str) -> Option<CursorEntry> {
    lock(&STATE)
        .as_ref()?
        .cursors
        .get(route_key)
        .filter(|e| !e.ip.is_empty())
        .cloned()
}

/// 提交游标到内存并标记待写游标文件。
pub(crate) fn cursor_commit(route_key: &str, entry: &CursorEntry) {
    {
        let mut g = lock(&STATE);
        let Some(st) = g.as_mut() else { return };
        st.cursors.insert(route_key.to_string(), entry.clone());
    }
    schedule_save(true, false);
}

/// 删除指定路由键游标（连 ECH 记录）并标记待写游标文件；不存在则不动。
pub(crate) fn cursor_remove(route_key: &str) {
    let removed = {
        let mut g = lock(&STATE);
        match g.as_mut() {
            Some(st) => st.cursors.remove(route_key).is_some(),
            None => false,
        }
    };
    if removed {
        schedule_save(true, false);
    }
}

/// 清游标（内容域不处理），供外部按路由键清除。
pub fn cursor_clear_key(route_key: &str) {
    cursor_remove(route_key);
}

/// 清空内存游标并标记待写游标文件，压缩能力表与文件原样保留（测速收尾调用）。
pub fn clear_cursors() {
    let cleared = {
        let mut g = lock(&STATE);
        match g.as_mut() {
            Some(st) => {
                st.cursors.clear();
                true
            }
            None => false,
        }
    };
    if cleared {
        schedule_save(true, false);
    }
}

/// 查域名压缩能力，未知返回 Any。
pub(crate) fn encoding_of(host: &str) -> Encoding {
    let h = host.to_ascii_lowercase();
    let g = lock(&STATE);
    g.as_ref()
        .and_then(|st| st.encoding.get(&h))
        .map(|code| Encoding::from_code(code))
        .unwrap_or(Encoding::Any)
}

/// 首次得出压缩结论时记表并标记待写压缩文件，已有结论不覆盖。
pub(crate) fn note_encoding(host: &str, enc: Encoding) -> bool {
    let Some(value) = enc.code() else {
        return false;
    };
    let h = host.to_ascii_lowercase();
    {
        let mut g = lock(&STATE);
        let Some(st) = g.as_mut() else {
            return false;
        };
        if st.encoding.contains_key(&h) {
            return false;
        }
        st.encoding.insert(h, value.to_string());
    }
    schedule_save(false, true);
    true
}

/// 测试专用：内存态读取游标 IP。
#[cfg(test)]
pub(crate) fn cursor_of(route_key: &str) -> Option<String> {
    cursor_for(route_key).map(|e| e.ip)
}

/// 测试专用：内存态读取整条游标（含 ECH）。
#[cfg(test)]
pub(crate) fn cursor_entry_of(route_key: &str) -> Option<CursorEntry> {
    cursor_for(route_key)
}

/// 测试专用：设置数据目录和内存游标（不主动写盘）。
#[cfg(test)]
pub(crate) fn install_test(data_dir: &Path, marks: &[(String, String)]) {
    let mut save = lock(&SAVE_WAIT);
    save.dirty_cursors = false;
    save.dirty_encoding = false;
    save.deadline = None;
    SAVE_CV.notify_one();
    *lock(&DIR) = Some(data_dir.to_path_buf());
    let keys: std::collections::HashSet<String> =
        crate::resolver::cursor_keys().into_iter().collect();
    let mut map = HashMap::new();
    for (key, raw) in marks {
        if let Some(entry) = parse_entry(raw) {
            if keys.is_empty() || keys.contains(key) {
                map.insert(key.clone(), entry);
            }
        }
    }
    *lock(&STATE) = Some(RuntimeState {
        cursors: map,
        encoding: HashMap::new(),
    });
}

/// 测试专用：清空压缩能力表。
#[cfg(test)]
pub(crate) fn clear_encoding_table() {
    let mut g = lock(&STATE);
    if let Some(st) = g.as_mut() {
        st.encoding.clear();
    }
}

/// 测试专用：写入一条压缩能力（只改内存不写盘）。
#[cfg(test)]
pub(crate) fn set_encoding_for_test(host: &str, value: &str) {
    let mut g = lock(&STATE);
    state_mut(&mut g)
        .encoding
        .insert(host.to_ascii_lowercase(), value.to_string());
}

/// 测试专用：只改内存压缩表不写盘。
#[cfg(test)]
pub(crate) fn note_encoding_in_memory(host: &str, enc: Encoding) -> bool {
    let Some(value) = enc.code() else {
        return false;
    };
    let h = host.to_ascii_lowercase();
    let mut g = lock(&STATE);
    let st = state_mut(&mut g);
    if st.encoding.contains_key(&h) {
        return false;
    }
    st.encoding.insert(h, value.to_string());
    true
}

#[cfg(test)]
#[path = "tests/robot/cursor_file.rs"]
mod tests;
