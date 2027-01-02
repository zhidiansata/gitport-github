//! 运行态缓存：`.cache/runtime.json`，装串发游标与域名压缩能力两张表。
//! 每次变化立即把两张表一起原子写回，任一写盘都保留另一边。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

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
/// 数据目录（程序目录），运行缓存文件位于其下 `.cache/runtime.json`。
static DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

fn runtime_path(dir: &Path) -> PathBuf {
    dir.join(".cache").join("runtime.json")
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

/// 解析运行缓存正文：根必须是 JSON 对象，两块存在时必须是字符串值对象。
fn parse_runtime_file(raw: &str) -> Result<RuntimeState, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    let obj = root
        .as_object()
        .ok_or_else(|| "根必须是 JSON 对象".to_string())?;
    let mut out = RuntimeState::default();
    if let Some(v) = obj.get("cursors") {
        let cursors = v
            .as_object()
            .ok_or_else(|| "cursors 必须是 JSON 对象".to_string())?;
        for (key, val) in cursors {
            let value = val
                .as_str()
                .ok_or_else(|| format!("游标值类型不合法({key}): 必须是字符串"))?;
            if let Some(entry) = parse_entry(value) {
                if !key.is_empty() {
                    out.cursors.insert(key.clone(), entry);
                }
            }
        }
    }
    if let Some(v) = obj.get("encoding") {
        let encoding = v
            .as_object()
            .ok_or_else(|| "encoding 必须是 JSON 对象".to_string())?;
        for (key, val) in encoding {
            let value = val
                .as_str()
                .ok_or_else(|| format!("压缩值类型不合法({key}): 必须是字符串"))?;
            if !key.is_empty() {
                out.encoding
                    .insert(key.to_ascii_lowercase(), value.to_string());
            }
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

fn push_section(out: &mut String, name: &str, pairs: &[(String, String)], last: bool) {
    out.push_str(&format!("  \"{name}\": "));
    if pairs.is_empty() {
        out.push_str("{}");
    } else {
        out.push_str("{\n");
        for (i, (k, v)) in pairs.iter().enumerate() {
            if i > 0 {
                out.push_str(",\n");
            }
            let ks = serde_json::to_string(k).expect("JSON 序列化不会失败");
            let vs = serde_json::to_string(v).expect("JSON 序列化不会失败");
            out.push_str(&format!("    {ks}: {vs}"));
        }
        out.push_str("\n  }");
    }
    if !last {
        out.push(',');
    }
    out.push('\n');
}

fn render_runtime(st: &RuntimeState) -> String {
    let keys = crate::resolver::cursor_keys();
    let cursor_rows: Vec<(String, String)> = canonicalize(st.cursors.clone(), &keys)
        .into_iter()
        .map(|(k, e)| (k, encode_entry(&e)))
        .collect();
    let mut enc_rows: Vec<(String, String)> = st
        .encoding
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    enc_rows.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = String::from("{\n");
    push_section(&mut out, "cursors", &cursor_rows, false);
    push_section(&mut out, "encoding", &enc_rows, true);
    out.push_str("}\n");
    out
}

fn persist_state(st: &RuntimeState) {
    let Some(dir) = lock(&DIR).clone() else {
        return;
    };
    let data = render_runtime(st);
    let path = runtime_path(&dir);
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            crate::logger::crash(&format!("[运行缓存] 建目录失败: {e}"));
            return;
        }
    }
    if let Err(e) = crate::base::write_atomic(&path, data.as_bytes()) {
        crate::logger::crash(&format!("[运行缓存] runtime.json 写盘失败: {e}"));
    }
}

/// 启动时装载运行缓存；文件不存在则两张表都空着，不先写空文件。
pub fn init(data_dir: &Path) -> Result<(), String> {
    *lock(&DIR) = Some(data_dir.to_path_buf());
    let path = runtime_path(data_dir);
    let mut st = if path.exists() {
        let raw = std::fs::read_to_string(&path).map_err(|e| format!("读取失败({e})"))?;
        parse_runtime_file(&raw)?
    } else {
        RuntimeState::default()
    };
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

/// 提交游标并落盘（连同压缩能力表一起写）。
pub(crate) fn cursor_commit(route_key: &str, entry: &CursorEntry) {
    let mut g = lock(&STATE);
    let Some(st) = g.as_mut() else { return };
    st.cursors.insert(route_key.to_string(), entry.clone());
    persist_state(st);
}

/// 删除指定路由键游标（连 ECH 记录）并落盘；不存在则不动。
pub(crate) fn cursor_remove(route_key: &str) {
    let mut g = lock(&STATE);
    let Some(st) = g.as_mut() else { return };
    if st.cursors.remove(route_key).is_some() {
        persist_state(st);
    }
}

/// 清游标（内容域不处理），供外部按路由键清除。
pub fn cursor_clear_key(route_key: &str) {
    cursor_remove(route_key);
}

/// 清空内存游标并落盘，压缩能力表原样保留（测速收尾调用）。
pub fn clear_cursors() {
    let mut g = lock(&STATE);
    if let Some(st) = g.as_mut() {
        st.cursors.clear();
        persist_state(st);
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

/// 首次得出压缩结论时记表并落盘（连同游标表一起写），已有结论不覆盖。
pub(crate) fn note_encoding(host: &str, enc: Encoding) -> bool {
    let Some(value) = enc.code() else {
        return false;
    };
    let h = host.to_ascii_lowercase();
    let mut g = lock(&STATE);
    let Some(st) = g.as_mut() else {
        return false;
    };
    if st.encoding.contains_key(&h) {
        return false;
    }
    st.encoding.insert(h, value.to_string());
    persist_state(st);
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
