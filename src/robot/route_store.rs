//! 路由表装载与落盘：严格解析 routes.json、构造节点；归属机器人，路由表是拨号拓扑，实测延迟由这里读写。

use crate::util::{lock, LogFn};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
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
    let parsed = parse_routes(TEST_SEED);
    assert!(
        parsed.errors.is_empty(),
        "测试夹具 routes_seed.json 应通过严格校验: {:?}",
        parsed.errors
    );
    parsed.doc
}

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

/// routes.json 解析结果：各分区独立成败，坏分区只留空并记错误，其余分区照常可用。
pub(crate) struct ParsedRoutes {
    pub(crate) doc: TopoDoc,
    pub(crate) errors: Vec<String>,
}

fn parse_ips_section(value: serde_json::Value) -> Result<Vec<route::IpSpec>, String> {
    let ips_arr = value.as_array().ok_or_else(|| "ips 必须是数组".to_string())?;
    if ips_arr.is_empty() {
        return Err("ips 不能为空数组".to_string());
    }
    let mut out = Vec::with_capacity(ips_arr.len());
    for (i, item) in ips_arr.iter().enumerate() {
        if let Some(ech) = item.get("ech") {
            if !ech.is_string() {
                return Err(format!("ips[{i}] ech 必须是字符串"));
            }
        }
        let spec: route::IpSpec = serde_json::from_value(item.clone())
            .map_err(|e| format!("ips[{i}] 字段不合法: {e}"))?;
        validate_node(&spec).map_err(|e| format!("ips[{i}] {e}"))?;
        out.push(spec);
    }
    Ok(out)
}

fn parse_content_section(value: Option<serde_json::Value>) -> Result<Vec<String>, String> {
    let Some(routes_val) = value else {
        return Ok(Vec::new());
    };
    let map = routes_val
        .as_object()
        .ok_or_else(|| "routes 必须是对象".to_string())?;
    let Some(content_val) = map.get("content") else {
        return Ok(Vec::new());
    };
    let arr = content_val
        .as_array()
        .ok_or_else(|| "routes.content 必须是字符串数组".to_string())?;
    let mut out = Vec::with_capacity(arr.len());
    for (i, v) in arr.iter().enumerate() {
        let s = v
            .as_str()
            .ok_or_else(|| format!("routes.content[{i}] 必须是字符串"))?;
        validate_literal_key(s).map_err(|e| format!("routes.content[{i}] {e}"))?;
        if out.iter().any(|c| c == s) {
            return Err(format!("routes.content[{i}] 重复域名 {s:?}"));
        }
        out.push(s.to_string());
    }
    Ok(out)
}

fn parse_intent_section(value: Option<serde_json::Value>) -> Result<Vec<IntentRow>, String> {
    let Some(intent_val) = value else {
        return Ok(Vec::new());
    };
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
    let mut out = Vec::new();
    for intent in ["intercept", "download", "cache", "shard"] {
        if let Some((_, patterns)) = found.iter().find(|(k, _)| k == intent) {
            out.push(IntentRow {
                intent: intent.to_string(),
                patterns: patterns.clone(),
            });
        }
    }
    Ok(out)
}

/// 解析 routes.json：JSON 语法/根错误整份空表；否则 ips / routes.content / intentTable 三段各自独立解析。
pub(crate) fn parse_routes(raw: &str) -> ParsedRoutes {
    let root: serde_json::Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(e) => {
            return ParsedRoutes {
                doc: TopoDoc::default(),
                errors: vec![format!("不是合法 JSON: {e}")],
            };
        }
    };
    let mut obj = match root {
        serde_json::Value::Object(m) => m,
        _ => {
            return ParsedRoutes {
                doc: TopoDoc::default(),
                errors: vec!["根必须是 JSON 对象".to_string()],
            };
        }
    };
    let mut doc = TopoDoc::default();
    let mut errors = Vec::new();
    match obj.remove("ips") {
        None => errors.push("缺少 ips 段".to_string()),
        Some(v) => match parse_ips_section(v) {
            Ok(ips) => doc.ips = ips,
            Err(e) => errors.push(e),
        },
    }
    match parse_content_section(obj.remove("routes")) {
        Ok(content) => doc.content = content,
        Err(e) => errors.push(e),
    }
    match parse_intent_section(obj.remove("intentTable")) {
        Ok(intent_table) => doc.intent_table = intent_table,
        Err(e) => errors.push(e),
    }
    ParsedRoutes { doc, errors }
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

    format!("{{\n{}\n}}\n", parts.join(",\n\n"))
}

fn json_of<T: Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("JSON 序列化不会失败")
}

/// routes.json 写盘互斥。
static ROUTES_SAVE_LOCK: Mutex<()> = Mutex::new(());

fn write_routes_file(path: &Path) {
    let _guard = ROUTES_SAVE_LOCK.lock().unwrap_or_else(|p| p.into_inner());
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

    let (doc, errors) = match std::fs::read_to_string(&path) {
        Ok(raw) => {
            let parsed = parse_routes(&raw);
            (parsed.doc, parsed.errors)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (
            TopoDoc::default(),
            vec!["文件不存在".to_string()],
        ),
        Err(e) => (
            TopoDoc::default(),
            vec![format!("读取失败({e})")],
        ),
    };
    for err in &errors {
        if let Some(l) = log.as_ref() {
            l(&format!(
                "[串发] routes.json 无效: {err}; 对应分区按空处理，其余可用分区照常生效"
            ));
        }
    }
    let TopoDoc {
        ips,
        content,
        intent_table,
    } = doc;
    let nodes: Vec<route::IpNode> = ips.into_iter().map(node_from_valid).collect();
    route::install(nodes, content);
    crate::server::mitm::intent::install_rows(intent_table);
    crate::robot::hands::serial_install(&last_ip);
}

fn node_from_valid(spec: route::IpSpec) -> route::IpNode {
    route::IpNode {
        ip: spec.ip,
        hosts: spec.hosts,
        latency: AtomicU64::new(spec.latency.unwrap_or(0)),
        ech: spec.ech,
    }
}

/// 测试专用：IpSpec → 运行时节点，只校验不修改，不合规返回具体原因。
#[cfg(test)]
pub(crate) fn build_node(spec: route::IpSpec) -> Result<route::IpNode, String> {
    validate_node(&spec)?;
    Ok(node_from_valid(spec))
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