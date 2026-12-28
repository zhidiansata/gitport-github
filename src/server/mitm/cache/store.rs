//! 存储策略：域名/路径分类、夹层与容量、入库资格（状态码/类型门/首页闸门页检查）、首页 7 天过期。
//! 容量只在入库时检查，超限按访问时间从旧到新淘汰；正常命中与刷新时间戳不增加容量，不做常驻后台清扫。
//! 数据库读写全部通过 cache_db 工具包完成。

use super::cache_db;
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

/// 域分类单点：host+path → (Kind, 夹层名)。只收资产（js/css/font）与 github.com 首页快照；图片/媒体全在 routes.json 归 shard，不进库存。
/// github.com 域下 /assets-cdn/worker/ 前缀（剥 query 后看前缀）按资产待遇（分片拉取、类型门、独立夹层）；带内容哈希的静态 js，与首页快照性质完全不同，不混进首页 keep。
fn classify(host: &str, path: &str) -> Option<(Kind, &'static str)> {
    match host {
        "github.githubassets.com" => Some((Kind::Assets, "assets/githubassets")),
        "viewscreen.githubusercontent.com" => Some((Kind::Whole, "assets/viewscreen")),
        "github.com" => Some(
            if path.split('?').next().unwrap_or("").starts_with("/assets-cdn/worker/") {
                (Kind::Assets, "assets/github")
            } else {
                (Kind::Home, "keep")
            },
        ),
        _ => None,
    }
}

/// 夹层名：assets/ 大夹下按域名分 githubassets / viewscreen / github 三个子夹（各自独立容量域互不挤占）；
/// github.com 再按 path 拆两行——worker 资产进 assets/github，首页进 keep。
#[cfg(test)]
fn shelf_of(host: &str, path: &str) -> &'static str {
    classify(host, path).map(|(_, s)| s).unwrap_or("keep")
}

/// 库存域分类（URL 表）：Assets 走分片器、Whole 自管整包 GET（viewscreen 接受 Range 但分段不可靠，不蹭 get_direct 预算）、Home 首页随请求行。
pub(crate) enum Kind {
    Assets,
    Whole,
    Home,
}

/// 按 host + path 分域（查 classify 单表；None = 非库存域）。
pub(crate) fn kind(host: &str, path: &str) -> Option<Kind> {
    classify(host, path).map(|(k, _)| k)
}

/// 首页快照保鲜期（毫秒）：7 天；以入库时间 created_at 判定，避免常访问页面永不更新。
const HOME_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// 入库时顺带清理过期 keep 条目的最小间隔：1 小时。
const KEEP_SWEEP_INTERVAL_MS: u64 = 60 * 60 * 1000;

static LAST_KEEP_SWEEP_MS: AtomicU64 = AtomicU64::new(0);

/// 过期判定（纯函数供钉子）：时间戳超保鲜期 = 过期；ts=0 保守按不过期。
pub(crate) fn is_expired(ts_ms: u64, now_ms: u64) -> bool {
    ts_ms != 0 && now_ms.saturating_sub(ts_ms) > HOME_TTL_MS
}

/// 顺带清扫节流判定（纯函数供钉子）：从未清扫，或距上次已满一小时。
fn keep_sweep_due(last_ms: u64, now_ms: u64) -> bool {
    last_ms == 0 || now_ms.saturating_sub(last_ms) >= KEEP_SWEEP_INTERVAL_MS
}

/// 入库时顺带触发一轮 keep 过期清理（最多一小时一次，不做常驻后台清扫）。
fn maybe_sweep_keep() {
    let now = crate::util::now_ms();
    let last = LAST_KEEP_SWEEP_MS.load(Ordering::Relaxed);
    if !keep_sweep_due(last, now) {
        return;
    }
    if LAST_KEEP_SWEEP_MS
        .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_err()
    {
        return;
    }
    sweep_keep();
}

/// 入库时顺带清扫过期超过一小时的 keep 条目，最多一小时扫一次。
pub(crate) fn sweep_keep() {
    let cutoff = crate::util::now_ms()
        .saturating_sub(HOME_TTL_MS)
        .saturating_sub(KEEP_SWEEP_INTERVAL_MS);
    let _ = cache_db::sweep_keep(cutoff);
}

/// 取响应头里的某个值（按名字大小写不敏感，返回第一个）。
fn header_value<'a>(hdrs: &'a [Vec<String>], name: &str) -> Option<&'a str> {
    hdrs.iter()
        .find(|p| {
            p.first()
                .is_some_and(|k| k.eq_ignore_ascii_case(name))
        })
        .and_then(|p| p.get(1))
        .map(String::as_str)
}

/// 正文压缩编码：gzip/br/zstd/deflate，其余 identity。
fn body_encoding(v: &str) -> &'static str {
    let t = v.trim();
    if t.eq_ignore_ascii_case("gzip") {
        "gzip"
    } else if t.eq_ignore_ascii_case("br") {
        "br"
    } else if t.eq_ignore_ascii_case("zstd") {
        "zstd"
    } else if t.eq_ignore_ascii_case("deflate") {
        "deflate"
    } else {
        "identity"
    }
}

/// 闸门页标记：GitHub 拿这些页顶替你请求的 URL 回 200，存下会一直显示。
const GATE_MARKERS: &[&str] = &[
    "verify your two-factor authentication",
    "one-time verification of your recently configured 2fa",
    "two_factor_verification",
    "sessions/verified-device",
    "confirm your password",
    "your account has been suspended",
    "you have exceeded a secondary rate limit",
];

/// 首页闸门页检查只看开头最多 8KB 解压明文；不全文解压、不设解压后大小门槛、不查完整 HTML。
const GATE_SNIFF_BYTES: usize = 8 * 1024;

/// 首页门检：开头最多 8KB 明文不含闸门页标记；解压结果检查完即丢弃，不用于入库。
/// 响应头 no-store 是给浏览器看的，代理不据此拒存；缓存资格由分诊表和内容门决定。
fn home_reject_reason(body: &[u8], enc: &str) -> Result<(), &'static str> {
    let head_bytes = super::super::defuse::decompress_partial(body, enc, GATE_SNIFF_BYTES);
    let head = String::from_utf8_lossy(&head_bytes[..head_bytes.len().min(GATE_SNIFF_BYTES)])
        .to_lowercase();
    if GATE_MARKERS.iter().any(|m| head.contains(m)) {
        return Err("闸门页");
    }
    Ok(())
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
/// 首页保持上游原始压缩正文与 content-encoding，只把 content-length 修正为原始字节长度；Set-Cookie 不写入缓存。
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
    let mut stored: Vec<Vec<String>> = hdrs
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
        Kind::Home => {
            let enc = header_value(&stored, "content-encoding")
                .map(body_encoding)
                .unwrap_or("identity");
            home_reject_reason(body, enc).map_err(str::to_string)?;
            stored.retain(|p| {
                !p.first()
                    .is_some_and(|k| k.eq_ignore_ascii_case("content-length"))
            });
            stored.push(vec!["content-length".to_string(), body.len().to_string()]);
        }
    }
    let headers_json = serde_json::to_vec(&stored).map_err(|e| e.to_string())?;
    cache_db::store(url, shelf, headers_json, body.to_vec(), shelf_cap(shelf))?;
    maybe_sweep_keep();
    Ok(true)
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/store.rs"]
mod store_tests;

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/manage.rs"]
mod manage_tests;