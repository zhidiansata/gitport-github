//! 分诊表：从 routes.json 读回的四键表（拦截/下载/缓存/通用分片，值是一批网址模式，写在 routes.json 的 intentTable），按"剥掉查询串的精确网址"查表定去向。
//! 请求网址先剥掉 `?` 及其后全部内容——token、签名、过期时间这些凭据都在这一段，剥掉后同一资源恒得同一网址。
//! 命中哪键走哪类：拦截→本地 204，下载→转交 CLI，缓存→只收资产与个别 HTML，通用分片→分片拉取器（图片/媒体全归此类，不查库存不落盘）；四键都不中→直连。表缺段/坏损按空表处理（全部请求落直连），修好 routes.json 重启即恢复。
//! 表项写法：`域名`=全域：该域任意路径都算命中；`域名/路径`=精确网址（剥掉查询串后比）；`域名/路径*后缀`=通配：`*` 匹配任意串；
//! `域名/路径.{字典名}`=后缀字典：一条展开成多条（见 DICTS，字典仍在代码）；`*.{字典名}`=通配后缀字典：任意域，路径以此后缀结尾。

use crate::robot::route_store::IntentRow;
use std::sync::{LazyLock, Mutex};

/// 去向（表的三个键）。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Intent {
    /// 拦截：本地吞掉，回 204。
    Intercept,
    /// 下载：转交下载器；同时是建通道走竞速的域。
    Download,
    /// 缓存：进缓存机构。
    Cache,
    /// 通用分片：直接调分片拉取器（不查库存、不落盘），图片/媒体全归此类。
    Shard,
}

/// 后缀字典：表项里 `.{名字}` 引用这里的一组后缀。写一条代表多条网址。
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

/// 把表行展开后缀字典成 (去向, 模式清单)；字典名不认识的模式原样保留。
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

/// 分诊表真源（原始行 + 展开结果同一把锁）：由 routes.json 装载时 install，人手改磁盘重启生效；初始为空表（全部请求落直连），启动装载 routes.json 后才有内容。
static TABLE: LazyLock<Mutex<Table>> = LazyLock::new(|| {
    Mutex::new(Table {
        rows: Vec::new(),
        expanded: Vec::new(),
    })
});

/// 装载分诊表（routes.json 解析后调用）。
pub(crate) fn install_rows(rows: Vec<IntentRow>) {
    let expanded = expand(&rows);
    *TABLE.lock().unwrap_or_else(|p| p.into_inner()) = Table { rows, expanded };
}

/// 当前分诊表原始行快照（供 routes.json 写回；人手可编辑）。
pub(crate) fn rows_snapshot() -> Vec<IntentRow> {
    TABLE.lock().unwrap_or_else(|p| p.into_inner()).rows.clone()
}

/// 代码默认分诊表已删：分诊表唯一真源 = routes.json 的 intentTable；表缺失/损坏时为空表——全部请求落直连（功能不断，失去加速特性），修好 routes.json 重启即恢复。

/// 通配匹配：`*` 匹配任意串，其余字节按序相等。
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

/// 查表：给域名和路径（可带查询串），返回命中的去向；三键都不中返回 None（直连）。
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
            // 含 `/` 或 `*` 的按通配匹配整条 host+path（`*.{media}` 展开成 `*.png` 这类通配后缀字典，必须走这里）；
            // 纯域名行走精确相等，不让路径混进域名匹配。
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

/// 库存落盘判定用：资产后缀（DICTS[0]，js/mjs/css/woff/woff2/ttf/otf）。与路由表 `.{asset}` 通配同字典，语义同源——
/// viewscreen 页面/埋点不是资产，只拉直答不落盘；CSS/JS 才入库。媒体后缀（DICTS[1]）只在 routes.json 的 shard 展开里用，库存不认。
pub(crate) fn is_asset_suffix(path: &str) -> bool {
    let p = path.split('?').next().unwrap_or(path).to_ascii_lowercase();
    DICTS[0].1.iter().any(|e| p.ends_with(*e))
}

#[cfg(test)]
#[path = "../../tests/intent.rs"]
pub(crate) mod intent_tests;
