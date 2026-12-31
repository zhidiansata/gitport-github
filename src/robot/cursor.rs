//! 串发游标：内存表、落盘格式与规范排序。

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use crate::base::lock;
use crate::robot::route;

/// 串发路由游标表，内容域不记游标。
static SERIAL: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// 安装串发表。
pub(crate) fn serial_install(last_ip: &[(String, String)]) {
    let keys: HashSet<String> = route::cursor_keys().into_iter().collect();
    let mut tab = HashMap::new();
    for (key, ip) in last_ip {
        if !ip.is_empty() && keys.contains(key) {
            tab.insert(key.clone(), ip.clone());
        }
    }
    *lock(&SERIAL) = Some(tab);
}

/// 回写串发游标，空值删键。
pub fn cursor_note(host: &str, ip: &str) {
    let Some(row) = route::route_for(host) else {
        return;
    };
    if row.content {
        return;
    }
    let key = row.key.clone();
    if let Some(t) = lock(&SERIAL).as_mut() {
        if ip.is_empty() {
            t.remove(&key);
        } else {
            t.insert(key, ip.to_string());
        }
    }
}

/// 清游标，内容域不处理。
pub fn cursor_clear(host: &str) {
    cursor_note(host, "");
}

/// 读取串发游标。
pub(crate) fn cursor_for(route_key: &str) -> Option<String> {
    lock(&SERIAL)
        .as_ref()?
        .get(route_key)
        .cloned()
        .filter(|s| !s.is_empty())
}

/// 提交游标并返回全量快照。
pub(crate) fn cursor_commit(route_key: &str, ip: &str) -> Vec<(String, String)> {
    let mut g = lock(&SERIAL);
    let Some(t) = g.as_mut() else { return Vec::new() };
    t.insert(route_key.to_string(), ip.to_string());
    t.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// 测试专用：内存态读取游标。
#[cfg(test)]
pub(crate) fn cursor_of(route_key: &str) -> Option<String> {
    lock(&SERIAL).as_ref()?.get(route_key).cloned()
}

/// 清空内存游标。
pub fn clear_cursors() {
    let mut g = lock(&SERIAL);
    if let Some(t) = g.as_mut() {
        t.clear();
    }
}

/// 串发游标表，丢弃空值、表外旧键并按路由键排序。
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub(crate) struct LastIpTable(pub(crate) Vec<(String, String)>);

impl LastIpTable {
    pub(crate) fn from_marks(marks: impl IntoIterator<Item = (String, String)>) -> Self {
        let marks: Vec<(String, String)> = marks
            .into_iter()
            .filter(|(_, ip)| !ip.is_empty())
            .collect();
        let keys = route::cursor_keys();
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

impl serde::Serialize for LastIpTable {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_map(
            self.0
                .iter()
                .filter(|(_, ip)| !ip.is_empty())
                .map(|(k, v)| (k, v)),
        )
    }
}

impl<'de> serde::Deserialize<'de> for LastIpTable {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::from_marks(HashMap::<String, String>::deserialize(d)?))
    }
}
