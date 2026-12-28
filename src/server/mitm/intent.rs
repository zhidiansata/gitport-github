//! 分诊表：按剥掉查询串的 URL 查 routes.json 的 intentTable 决定去向，支持域名、精确网址、通配和后缀字典。

use crate::robot::route_store::IntentRow;
use std::sync::{LazyLock, Mutex};

/// 分诊去向。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Intent {
    /// 拦截：本地返回 204。
    Intercept,
    /// 下载：转交下载器。
    Download,
    /// 缓存：交给缓存模块。
    Cache,
    /// 通用分片：直接分片拉取，不查缓存。
    Shard,
}

/// 后缀字典：` .{名字}` 展开为多条网址。
const DICTS: &[(&str, &[&str])] = &[
    ("asset", &["js", "mjs", "css", "woff", "woff2", "ttf", "otf"]),
    (
        "media",
        &["png", "jpg", "jpeg", "gif", "webp", "svg", "mp4", "webm", "mov"],
    ),
];

fn intent_from_name(name: &str) -> Option<Intent> {
    match name {
        "intercept" => Some(Intent::Intercept),
        "download" => Some(Intent::Download),
        "cache" => Some(Intent::Cache),
        "shard" => Some(Intent::Shard),
        _ => None,
    }
}

/// 展开后缀字典，未知字典名原样保留。
fn expand(rows: &[IntentRow]) -> Vec<(Intent, Vec<String>)> {
    rows.iter()
        .filter_map(|r| {
            let intent = intent_from_name(&r.intent)?;
            let mut out = Vec::new();
            for item in &r.patterns {
                if let (Some(open), Some(close)) = (item.find(".{"), item.find('}')) {
                    let dict_name = &item[open + 2..close];
                    let dict = DICTS
                        .iter()
                        .find(|(n, _)| *n == dict_name)
                        .map(|(_, s)| *s);
                    if let Some(dict) = dict {
                        for ext in dict {
                            out.push(format!("{}.{ext}", &item[..open]));
                        }
                        continue;
                    }
                }
                out.push(item.clone());
            }
            Some((intent, out))
        })
        .collect()
}

struct Table {
    rows: Vec<IntentRow>,
    expanded: Vec<(Intent, Vec<String>)>,
}

/// 分诊表真源，由 routes.json 装载。
static TABLE: LazyLock<Mutex<Table>> = LazyLock::new(|| {
    Mutex::new(Table {
        rows: Vec::new(),
        expanded: Vec::new(),
    })
});

/// 装载分诊表。
pub(crate) fn install_rows(rows: Vec<IntentRow>) {
    let expanded = expand(&rows);
    *TABLE.lock().unwrap_or_else(|p| p.into_inner()) = Table { rows, expanded };
}

/// 返回原始行快照供写回。
pub(crate) fn rows_snapshot() -> Vec<IntentRow> {
    TABLE.lock().unwrap_or_else(|p| p.into_inner()).rows.clone()
}

/// 分诊表唯一真源为 routes.json，缺失或损坏时为空表。

/// 通配匹配：`*` 匹配任意串。
fn glob_match(pat: &str, text: &str) -> bool {
    let p = pat.as_bytes();
    let t = text.as_bytes();
    let (mut i, mut j) = (0, 0);
    let mut star: Option<usize> = None;
    let mut retry = 0usize;
    while j < t.len() {
        if i < p.len() && (p[i] == b'*' || p[i] == t[j]) {
            if p[i] == b'*' {
                star = Some(i);
                retry = j;
                i += 1;
            } else {
                i += 1;
                j += 1;
            }
        } else if let Some(s) = star {
            i = s + 1;
            retry += 1;
            j = retry;
        } else {
            return false;
        }
    }
    while i < p.len() && p[i] == b'*' {
        i += 1;
    }
    i == p.len()
}

/// 查表返回命中的去向，未命中返回 None。
pub(crate) fn intent_of(host: &str, path: &str) -> Option<Intent> {
    let h = host.to_ascii_lowercase();
    let mut clean = path.split('?').next().unwrap_or(path).to_ascii_lowercase();
    if clean.is_empty() {
        clean.push('/');
    }
    let url = format!("{h}{clean}");
    let table = TABLE.lock().unwrap_or_else(|p| p.into_inner());
    for (intent, pats) in table.expanded.iter() {
        for pat in pats {
            // 含 `/` 或 `*` 按整条 host+path 通配匹配，纯域名走精确相等。
            let hit = if pat.contains('/') || pat.contains('*') {
                glob_match(pat, &url)
            } else {
                pat == &h
            };
            if hit {
                return Some(*intent);
            }
        }
    }
    None
}

#[cfg(test)]
#[path = "../../tests/intent.rs"]
pub(crate) mod intent_tests;
