//! 路由表装载与落盘：严格解析 routes.json、构造节点；归属机器人，路由表是拨号拓扑，实测延迟由这里读写。

use crate::util::{lock, LogFn};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

use crate::robot::route;

/// 路由表文件名：ips 节点实测数据，手改入口。
const ROUTES_FILE: &str = "routes.json";

/// 测试离线夹具种子（不联网、可重复）；生产无内置种子，routes.json 随发布包提供。
#[cfg(test)]
const TEST_SEED: &str = include_str!("../tests/fixtures/routes_seed.json");

/// 测试专用：用离线夹具装基线表。
#[cfg(test)]
pub(crate) fn seed_db() -> TopoDoc {
    parse_routes(TEST_SEED).expect("测试夹具 routes_seed.json 应通过严格校验")
}

/// 本次启动 routes.json 未成功装载时置位：测速/延迟回流落盘口拒绝覆盖用户文件。
static WRITE_BLOCKED: AtomicBool = AtomicBool::new(false);

static SERIAL_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
static SERIAL_LOG: Mutex<Option<LogFn>> = Mutex::new(None);

/// 总机分诊表一行：去向键（intercept/download/cache/shard）+ 网址模式清单；真源在 routes.json 人手可改，settings.json 不再持有此表。
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct IntentRow {
    pub(crate) intent: String,
    pub(crate) patterns: Vec<String>,
}

/// 路由表文档：ips 实测数据 + content 名单 + intentTable 分诊表（路由行由节点 hosts 并集自动派生）。
#[derive(Debug, Default)]
pub(crate) struct TopoDoc {
    pub(crate) ips: Vec<route::IpSpec>,
    pub(crate) content: Vec<String>,
    /// 总机分诊表：四键去向各自的网址模式清单，随 routes.json 分发、人手可改。
    pub(crate) intent_table: Vec<IntentRow>,
}

/// 路由键原文严格校验：非空、无任何空白、全小写、无尾点，且通过键语法（裸域名、`*.域名`、可选括号排除项）。
fn validate_literal_key(s: &str) -> Result<(), String> {
    if s.is_empty() {
        return Err("为空".to_string());
    }
    if s.chars().any(char::is_whitespace) {
        return Err(format!("{s:?} 含空白"));
    }
    if s != s.to_ascii_lowercase() {
        return Err(format!("{s:?} 必须全小写"));
    }
    if s.ends_with('.') {
        return Err(format!("{s:?} 不能带尾部 '.'"));
    }
    route::validate_key(s)
}

/// 节点严格校验：ip 为规范点分 IPv4；hosts 非空、逐项合规且不重复；ech 有值须为非空、无空白、全小写、无尾点。
pub(crate) fn validate_node(spec: &route::IpSpec) -> Result<(), String> {
    let ip = spec.ip.as_str();
    if ip != ip.trim() || ip.parse::<std::net::Ipv4Addr>().is_err() {
        return Err(format!(
            "ip {ip:?} 应为单个点分地址(每段 0~255，无空白/范围/CIDR)"
        ));
    }
    if spec.hosts.is_empty() {
        return Err("hosts 为空(节点不服务任何路由键)".to_string());
    }
    for (i, h) in spec.hosts.iter().enumerate() {
        validate_literal_key(h).map_err(|e| format!("hosts[{i}] {e}"))?;
        if spec.hosts[..i].iter().any(|prev| prev == h) {
            return Err(format!("hosts[{i}] 重复域名 {h:?}"));
        }
    }
    if let Some(ech) = &spec.ech {
        if ech.is_empty()
            || ech.chars().any(char::is_whitespace)
            || *ech != ech.to_ascii_lowercase()
            || ech.ends_with('.')
        {
            return Err(format!("ech {ech:?} 应为非空、无空白、全小写、无尾点的域名"));
        }
    }
    Ok(())
}

/// 严格解析 routes.json：JSON/schema/节点逐项校验，任何一处不合规返回具体原因（带位置），不清洗不改写。
pub(crate) fn parse_routes(raw: &str) -> Result<TopoDoc, String> {
    let root: serde_json::Value =
        serde_json::from_str(raw).map_err(|e| format!("不是合法 JSON: {e}"))?;
    let obj = root
        .as_object()
        .ok_or_else(|| "根必须是 JSON 对象".to_string())?;
    let mut doc = TopoDoc::default();

    let ips_value = obj.get("ips").ok_or_else(|| "缺少 ips 段".to_string())?;
    let ips_arr = ips_value
        .as_array()
        .ok_or_else(|| "ips 必须是数组".to_string())?;
    if ips_arr.is_empty() {
        return Err("ips 不能为空数组".to_string());
    }
    for (i, item) in ips_arr.iter().enumerate() {
        if let Some(ech) = item.get("ech") {
            if !ech.is_string() {
                return Err(format!("ips[{i}] ech 必须是字符串"));
            }
        }
        let spec: route::IpSpec = serde_json::from_value(item.clone())
            .map_err(|e| format!("ips[{i}] 字段不合法: {e}"))?;
        validate_node(&spec).map_err(|e| format!("ips[{i}] {e}"))?;
        doc.ips.push(spec);
    }

    // routes：只认 content 名单；其余键忽略（路由行由 ips 段 hosts 自动派生）。
    if let Some(routes_val) = obj.get("routes") {
        let map = routes_val
            .as_object()
            .ok_or_else(|| "routes 必须是对象".to_string())?;
        if let Some(content_val) = map.get("content") {
            let arr = content_val
                .as_array()
                .ok_or_else(|| "routes.content 必须是字符串数组".to_string())?;
            for (i, v) in arr.iter().enumerate() {
                let s = v
                    .as_str()
                    .ok_or_else(|| format!("routes.content[{i}] 必须是字符串"))?;
                validate_literal_key(s).map_err(|e| format!("routes.content[{i}] {e}"))?;
                if doc.content.iter().any(|c| c == s) {
                    return Err(format!("routes.content[{i}] 重复域名 {s:?}"));
                }
                doc.content.push(s.to_string());
            }
        }
    }

    // intentTable 总机分诊表（人手可改）：对象形式，键=去向四键、值=非空模式数组；输出按固定四键顺序。
    if let Some(intent_val) = obj.get("intentTable") {
        let map = intent_val
            .as_object()
            .ok_or_else(|| "intentTable 必须是对象".to_string())?;
        let mut found: Vec<(String, Vec<String>)> = Vec::new();
        for (intent, pats_val) in map {
            if !matches!(intent.as_str(), "intercept" | "download" | "cache" | "shard") {
                return Err(format!(
                    "intentTable 去向名 {intent:?} 不合法（只允许 intercept/download/cache/shard）"
                ));
            }
            let arr = pats_val
                .as_array()
                .ok_or_else(|| format!("intentTable[{intent}] 必须是字符串数组"))?;
            if arr.is_empty() {
                return Err(format!("intentTable[{intent}] 不能为空数组"));
            }
            let mut patterns = Vec::with_capacity(arr.len());
            for (i, v) in arr.iter().enumerate() {
                let s = v
                    .as_str()
                    .ok_or_else(|| format!("intentTable[{intent}][{i}] 必须是字符串"))?;
                if s.trim().is_empty() || s.trim() != s {
                    return Err(format!(
                        "intentTable[{intent}][{i}] 模式不能为空或带首尾空白"
                    ));
                }
                patterns.push(s.to_string());
            }
            found.push((intent.clone(), patterns));
        }
        for intent in ["intercept", "download", "cache", "shard"] {
            if let Some((_, patterns)) = found.iter().find(|(k, _)| k == intent) {
                doc.intent_table.push(IntentRow {
                    intent: intent.to_string(),
                    patterns: patterns.clone(),
                });
            }
        }
    }

    Ok(doc)
}

/// 落盘：ips 实测数据 + content 名单（路由行由节点 hosts 自动派生，不落盘）。
pub(crate) fn encode_routes() -> String {
    let mut parts: Vec<String> = Vec::new();

    // 测速值跟节点走：单 IP 一标量，未测(0)不写。
    let snapshot = route::nodes_snapshot();
    let nodes: Vec<String> = snapshot
        .iter()
        .map(|n| {
            let hosts: Vec<String> = n.hosts.iter().map(json_of).collect();
            let mut fields: Vec<String> = vec![
                format!("      \"ip\": {}", json_of(&n.ip)),
                format!("      \"hosts\": [{}]", hosts.join(", ")),
            ];
            let ms = n.latency.load(Ordering::Relaxed);
            if ms > 0 {
                fields.push(format!("      \"latency\": {}", ms));
            }
            if let Some(ech) = &n.ech {
                fields.push(format!("      \"ech\": {}", json_of(ech)));
            }
            format!("    {{\n{}\n    }}", fields.join(",\n"))
        })
        .collect();
    parts.push(format!("  \"ips\": [\n{}\n  ]", nodes.join(",\n")));

    // routes 只记 content 名单：查到 = 内容域，查不到 = 会话域（行由 ips 段派生）。
    let keys = route::content_keys_snapshot();
    if !keys.is_empty() {
        let list: Vec<String> = keys.iter().map(json_of).collect();
        parts.push(format!(
            "  \"routes\": {{\n    \"content\": [{}]\n  }}",
            list.join(", ")
        ));
    }

    // intentTable 总机分诊表：对象形式，键=去向、值=模式数组；从内存当前表写回，空表不写键（缺键=空表直连）。
    let intents = crate::server::mitm::intent::rows_snapshot();
    if !intents.is_empty() {
        let rows: Vec<String> = intents
            .iter()
            .map(|r| {
                let pats: Vec<String> = r.patterns.iter().map(json_of).collect();
                format!("    {}: [{}]", json_of(&r.intent), pats.join(", "))
            })
            .collect();
        parts.push(format!("  \"intentTable\": {{\n{}\n  }}", rows.join(",\n")));
    }

    format!("{{\n{}\n}}\n", parts.join(",\n"))
}

fn json_of<T: Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("JSON 序列化不会失败")
}

/// routes.json 写盘互斥。
static ROUTES_SAVE_LOCK: Mutex<()> = Mutex::new(());

fn write_routes_file(path: &Path) {
    let _guard = ROUTES_SAVE_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    if WRITE_BLOCKED.load(Ordering::Relaxed) {
        if let Some(l) = lock(&SERIAL_LOG).as_ref() {
            l("[串发] 本次启动 routes.json 未成功装载，拒绝写回");
        }
        return;
    }
    let data = encode_routes();
    if let Err(e) = crate::fsx::write_atomic(path, data.as_bytes()) {
        // 写盘失败必须留一行日志。
        if let Some(l) = lock(&SERIAL_LOG).as_ref() {
            l(&format!("[串发] routes.json 写盘失败: {e}"));
        }
    }
}

fn routes_path() -> PathBuf {
    let dir = lock(&SERIAL_DIR)
        .clone()
        .unwrap_or_else(|| PathBuf::from("."));
    dir.join(ROUTES_FILE)
}

/// 立即把内存表（含 latency 回流）落盘，冷启动保留延迟基线；本次装载无效时拒绝写入。
pub fn save_routes_now() {
    write_routes_file(&routes_path());
}

pub fn serial_load(data_dir: &Path, last_ip: Vec<(String, String)>, log: Option<LogFn>) {
    *lock(&SERIAL_DIR) = Some(data_dir.to_path_buf());
    *lock(&SERIAL_LOG) = log.clone();
    let path = routes_path();
    WRITE_BLOCKED.store(false, Ordering::Relaxed);

    let loaded: Result<(Vec<route::IpNode>, TopoDoc), String> = match std::fs::read_to_string(&path) {
        Ok(raw) => parse_routes(&raw).and_then(|doc| {
            let nodes: Vec<route::IpNode> = doc
                .ips
                .iter()
                .cloned()
                .map(build_node)
                .collect::<Result<Vec<_>, _>>()?;
            Ok((nodes, doc))
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err("文件不存在".to_string()),
        Err(e) => Err(format!("读取失败({e})")),
    };
    match loaded {
        Ok((nodes, doc)) => {
            route::install(nodes, doc.content);
            crate::server::mitm::intent::install_rows(doc.intent_table);
            crate::robot::hands::serial_install(&last_ip);
        }
        Err(e) => {
            WRITE_BLOCKED.store(true, Ordering::Relaxed);
            if let Some(l) = log.as_ref() {
                l(&format!(
                    "[串发] routes.json 无效: {e}; 本次空表直连(全部请求直连)，不写盘，修正后重启"
                ));
            }
            route::install(Vec::new(), Vec::new());
            crate::server::mitm::intent::install_rows(Vec::new());
            crate::robot::hands::serial_install(&last_ip);
        }
    }
}

/// IpSpec → 运行时节点：只校验不修改，不合规返回具体原因。
pub(crate) fn build_node(spec: route::IpSpec) -> Result<route::IpNode, String> {
    validate_node(&spec)?;
    Ok(route::IpNode {
        ip: spec.ip,
        hosts: spec.hosts,
        latency: AtomicU64::new(spec.latency.unwrap_or(0)),
        ech: spec.ech,
    })
}

/// 测试专用：装种子路由表供不经过 routes.json 的用例。
#[cfg(test)]
pub(crate) fn install_seed_routes() {
    let seeds = seed_db();
    let nodes: Vec<route::IpNode> = seeds
        .ips
        .iter()
        .cloned()
        .map(|s| build_node(s).expect("种子节点应通过校验"))
        .collect();
    route::install(nodes, seeds.content);
    crate::server::mitm::intent::install_rows(seeds.intent_table);
}

#[cfg(test)]
#[path = "../tests/robot/route_store.rs"]
mod tests;