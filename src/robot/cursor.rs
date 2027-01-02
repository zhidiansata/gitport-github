//! 串发游标：机器人自己握着的游标表，独立落盘 `.cache/cursor.json`。
//! 文件格式：JSON 对象，值为 `IP` 或 `IP|ech:铺域名`。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::base::lock;
use crate::resolver::RouteInfo;

/// 一条游标：IP 与可选的 ECH 铺域名。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CursorEntry {
    pub(crate) ip: String,
    pub(crate) ech: Option<String>,
}

/// 串发路由游标表，内容域不记游标。
static SERIAL: Mutex<Option<HashMap<String, CursorEntry>>> = Mutex::new(None);
/// 数据目录（程序目录），游标文件位于其下 `.cache/cursor.json`。
static DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

fn cursor_path(dir: &Path) -> PathBuf {
    dir.join(".cache").join("cursor.json")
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

/// 解析游标文件正文：根必须是 JSON 对象，值为字符串。
pub(crate) fn parse_cursor_file(raw: &str) -> Result<HashMap<String, CursorEntry>, String> {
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
        if let Some(entry) = parse_entry(value) {
            if !key.is_empty() {
                out.insert(key.clone(), entry);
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

fn serialize_entries(entries: &[(String, CursorEntry)]) -> String {
    let mut out = String::from("{\n");
    for (i, (key, entry)) in entries.iter().enumerate() {
        if i > 0 {
            out.push_str(",\n");
        }
        let k = serde_json::to_string(key).expect("JSON 序列化不会失败");
        let v = serde_json::to_string(&encode_entry(entry)).expect("JSON 序列化不会失败");
        out.push_str(&format!("  {k}: {v}"));
    }
    if !entries.is_empty() {
        out.push('\n');
    }
    out.push_str("}\n");
    out
}

fn persist_map(map: &HashMap<String, CursorEntry>) {
    let Some(dir) = lock(&DIR).clone() else {
        return;
    };
    let keys = crate::resolver::cursor_keys();
    let entries = canonicalize(map.clone(), &keys);
    let data = serialize_entries(&entries);
    let path = cursor_path(&dir);
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            crate::logger::crash(&format!("[游标] 建目录失败: {e}"));
            return;
        }
    }
    if let Err(e) = crate::base::write_atomic(&path, data.as_bytes()) {
        crate::logger::crash(&format!("[游标] cursor.json 写盘失败: {e}"));
    }
}

/// 启动时装载游标文件；不存在则空表起步。
pub fn init(data_dir: &Path) -> Result<(), String> {
    *lock(&DIR) = Some(data_dir.to_path_buf());
    let path = cursor_path(data_dir);
    let map: HashMap<String, CursorEntry> = if path.exists() {
        let raw = std::fs::read_to_string(&path).map_err(|e| format!("读取失败({e})"))?;
        parse_cursor_file(&raw)?
    } else {
        HashMap::new()
    };
    let keys = crate::resolver::cursor_keys();
    let rows = canonicalize(map, &keys);
    let installed: HashMap<String, CursorEntry> = rows.into_iter().collect();
    *lock(&SERIAL) = Some(installed);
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
        let g = lock(&SERIAL);
        let existing = g.as_ref().and_then(|t| t.get(&route.key));
        if existing.is_some_and(|e| e.ip == ip) {
            return;
        }
    }
    let ech = crate::resolver::ech_in_route(&route.key, ip);
    cursor_commit(&route.key, &CursorEntry { ip: ip.to_string(), ech });
}

/// 读取串发游标。
pub(crate) fn cursor_for(route_key: &str) -> Option<CursorEntry> {
    lock(&SERIAL)
        .as_ref()?
        .get(route_key)
        .filter(|e| !e.ip.is_empty())
        .cloned()
}

/// 提交游标并落盘。
pub(crate) fn cursor_commit(route_key: &str, entry: &CursorEntry) {
    let mut g = lock(&SERIAL);
    let Some(t) = g.as_mut() else { return };
    t.insert(route_key.to_string(), entry.clone());
    persist_map(t);
}

/// 删除指定路由键游标（连 ECH 记录）并落盘；不存在则不动。
pub(crate) fn cursor_remove(route_key: &str) {
    let mut g = lock(&SERIAL);
    let Some(t) = g.as_mut() else { return };
    if t.remove(route_key).is_some() {
        persist_map(t);
    }
}

/// 清游标（内容域不处理），供外部按路由键清除。
pub fn cursor_clear_key(route_key: &str) {
    cursor_remove(route_key);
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

/// 清空内存游标并落盘为空（测速收尾调用）。
pub fn clear_cursors() {
    let mut g = lock(&SERIAL);
    if let Some(t) = g.as_mut() {
        t.clear();
        persist_map(t);
    }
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
    *lock(&SERIAL) = Some(map);
}

#[cfg(test)]
#[path = "../tests/robot/cursor_file.rs"]
mod tests;
