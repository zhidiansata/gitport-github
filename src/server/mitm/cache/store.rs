//! 存储策略：域名/路径分类、夹层与容量、入库资格（状态码/类型门）。
//! 容量只在入库时检查，超限按时间戳从旧到新淘汰；正常命中与刷新时间戳不增加容量，不做常驻后台清扫。
//! 数据库读写全部通过 cache_db 工具包完成。首页快照缓存已移除：GitHub 首页壳按版本换址（/、/dashboard、/feed），
//! 属"会变的数据"，不再收录（见 docs/CACHE.md 教训一）。

use super::cache_db;
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

/// 各资产夹层的独立逻辑容量上限（按 SUM(meta.size) 统计，互不挤占）：githubassets 15MiB、viewscreen 1.5MiB、主站 worker 100KiB。
const GITHUB_ASSETS_CAP_BYTES: u64 = 15 * 1024 * 1024;
const VIEWSCREEN_CAP_BYTES: u64 = 1536 * 1024;
const GITHUB_WORKER_CAP_BYTES: u64 = 100 * 1024;

/// 容量配置集中表：shelf 名 → 逻辑上限。keep 不在此表（仅 7 天过期）。
pub(crate) const SHELVES: &[(&str, u64)] = &[
    ("assets/githubassets", GITHUB_ASSETS_CAP_BYTES),
    ("assets/viewscreen", VIEWSCREEN_CAP_BYTES),
    ("assets/github", GITHUB_WORKER_CAP_BYTES),
];

#[cfg(test)]
pub(crate) static STORE_CAP_OVERRIDE: AtomicU64 = AtomicU64::new(0);

/// 测试覆盖单值；生产用各自默认。
fn cap(default: u64) -> u64 {
    #[cfg(test)]
    {
        let o = STORE_CAP_OVERRIDE.load(Ordering::Relaxed);
        if o != 0 {
            return o;
        }
    }
    default
}

/// 某 shelf 的逻辑容量上限；None = 不限容量（keep）。
pub(crate) fn shelf_cap(shelf: &str) -> Option<u64> {
    SHELVES
        .iter()
        .find(|(s, _)| *s == shelf)
        .map(|(_, c)| cap(*c))
}

/// 从完整 URL 取 path_and_query（含 query），供按路径分流用。
fn path_of_url(url: &str) -> String {
    url.parse::<http::Uri>()
        .ok()
        .and_then(|u| u.path_and_query().map(|p| p.as_str().to_string()))
        .unwrap_or_default()
}

/// 域分类单点：host+path → (Kind, 夹层名)。只收资产（js/css/font）；图片/媒体全在 routes.json 归 shard，不进库存。
/// github.com 域下仅 /assets-cdn/worker/ 前缀（剥 query 后看前缀）按资产待遇（分片拉取、类型门、独立夹层）；
/// 首页壳按版本换址（/、/dashboard、/feed），属"会变的数据"，不再收录。
fn classify(host: &str, path: &str) -> Option<(Kind, &'static str)> {
    match host {
        "github.githubassets.com" => Some((Kind::Assets, "assets/githubassets")),
        "viewscreen.githubusercontent.com" => Some((Kind::Whole, "assets/viewscreen")),
        "github.com" if path.split('?').next().unwrap_or("").starts_with("/assets-cdn/worker/") => {
            Some((Kind::Assets, "assets/github"))
        }
        _ => None,
    }
}

/// 夹层名：assets/ 大夹下按域名分 githubassets / viewscreen / github 三个子夹（各自独立容量域互不挤占）。
#[cfg(test)]
fn shelf_of(host: &str, path: &str) -> Option<&'static str> {
    classify(host, path).map(|(_, s)| s)
}

/// 库存域分类（URL 表）：Assets 走分片器、Whole 自管整包 GET（viewscreen 接受 Range 但分段不可靠，不蹭 get_direct 预算）。
pub(crate) enum Kind {
    Assets,
    Whole,
}

/// 按 host + path 分域（查 classify 单表；None = 非库存域）。
pub(crate) fn kind(host: &str, path: &str) -> Option<Kind> {
    classify(host, path).map(|(k, _)| k)
}

/// 资产类型门：只收 js/css/font（text/html 200 是错误页）。
fn asset_type_gate(hdrs: &[Vec<String>]) -> bool {
    hdrs.iter()
        .filter(|p| {
            p.first()
                .is_some_and(|k| k.eq_ignore_ascii_case("content-type"))
        })
        .filter_map(|p| p.get(1))
        .any(|ct| {
            let ct = ct.to_ascii_lowercase();
            ct.contains("javascript") || ct.contains("css") || ct.contains("font")
        })
}

/// 入库：非 200/类型门不过返回 Err；整包非资产后缀不归缓存，返回 Ok(false) 静默跳过；成功入库返回 Ok(true)。
/// Set-Cookie 不写入缓存。
pub(crate) fn put(
    url: &str,
    host: &str,
    status: u16,
    hdrs: &[Vec<String>],
    body: &[u8],
) -> Result<bool, String> {
    if status != 200 {
        return Err(format!("非 200({status})"));
    }
    let url_path = path_of_url(url);
    let Some((kind, shelf)) = classify(host, &url_path) else {
        return Err("非缓存域".to_string());
    };
    let stored: Vec<Vec<String>> = hdrs
        .iter()
        .filter(|p| {
            !p.first()
                .is_some_and(|k| k.eq_ignore_ascii_case("set-cookie"))
        })
        .cloned()
        .collect();
    match kind {
        Kind::Whole if !crate::server::mitm::intent::is_asset_suffix(url) => return Ok(false),
        Kind::Assets | Kind::Whole => {
            if !asset_type_gate(&stored) {
                return Err("资产类型门不过(非 js/css/font)".to_string());
            }
        }
    }
    let headers_json = serde_json::to_vec(&stored).map_err(|e| e.to_string())?;
    cache_db::store(url, shelf, headers_json, body.to_vec(), shelf_cap(shelf))?;
    Ok(true)
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/store.rs"]
mod store_tests;