//! 路由表装载与落盘：解析 routes.json 并读写实测延迟。
//! 不引用机器人、服务层与设置模块；分诊表快照原样保留供写回，由主程序取走安装。

use crate::base::{lock, LogFn};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::Mutex;

use crate::resolver::route;

/// 路由表文件名。
const ROUTES_FILE: &str = "routes.json";

/// 测试用离线夹具种子。
#[cfg(test)]
const TEST_SEED: &str = include_str!("../tests/fixtures/routes_seed.json");

/// 测试专用：装载离线基线表。
#[cfg(test)]
pub(crate) fn seed_db() -> TopoDoc {
    let parsed = parse_routes(TEST_SEED);
    assert!(
        parsed.errors.is_empty(),
        "测试夹具 routes_seed.json 应可解析: {:?}",
        parsed.errors
    );
    parsed.doc
}

static SERIAL_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
static SERIAL_LOG: Mutex<Option<LogFn>> = Mutex::new(None);
static INTENTS: Mutex<Vec<IntentRow>> = Mutex::new(Vec::new());

/// 分诊表一项：去向键与网址模式清单。
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct IntentRow {
    pub(crate) intent: String,
    pub(crate) patterns: Vec<String>,
}

/// routes.json 文档：ips、content 与 intentTable。
#[derive(Debug, Default)]
pub(crate) struct TopoDoc {
    pub(crate) ips: Vec<route::IpSpec>,
    pub(crate) content: Vec<String>,
    /// 总机分诊表，随 routes.json 分发。
    pub(crate) intent_table: Vec<IntentRow>,
}

/// routes.json 反序列化结构：只约束 JSON 形状与字段类型。
#[derive(Default, Deserialize)]
#[serde(default)]
struct RoutesFile {
    ips: Vec<route::IpSpec>,
    routes: RoutesSection,
    #[serde(rename = "intentTable")]
    intent_table: IntentTableDoc,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RoutesSection {
    content: Vec<String>,
}

/// 分诊表按固定四键读取，未知去向名忽略。
#[derive(Default, Deserialize)]
#[serde(default)]
struct IntentTableDoc {
    intercept: Option<Vec<String>>,
    download: Option<Vec<String>>,
    cache: Option<Vec<String>>,
    shard: Option<Vec<String>>,
}

impl IntentTableDoc {
    fn into_rows(self) -> Vec<IntentRow> {
        [
            ("intercept", self.intercept),
            ("download", self.download),
            ("cache", self.cache),
            ("shard", self.shard),
        ]
        .into_iter()
        .filter_map(|(intent, patterns)| {
            patterns.map(|patterns| IntentRow {
                intent: intent.to_string(),
                patterns,
            })
        })
        .collect()
    }
}

/// 解析结果：记录 JSON 语法或结构错误。
pub(crate) struct ParsedRoutes {
    pub(crate) doc: TopoDoc,
    pub(crate) errors: Vec<String>,
}

/// 解析 routes.json，直接反序列化，值不合法留给使用方处理。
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
    if !root.is_object() {
        return ParsedRoutes {
            doc: TopoDoc::default(),
            errors: vec!["根必须是 JSON 对象".to_string()],
        };
    }
    let file: RoutesFile = match serde_json::from_value(root) {
        Ok(f) => f,
        Err(e) => {
            return ParsedRoutes {
                doc: TopoDoc::default(),
                errors: vec![format!("字段类型不合法: {e}")],
            };
        }
    };
    let doc = TopoDoc {
        ips: file.ips,
        content: file.routes.content,
        intent_table: file.intent_table.into_rows(),
    };
    ParsedRoutes {
        doc,
        errors: Vec::new(),
    }
}

/// 落盘 ips 实测数据、content 名单与分诊表。
pub(crate) fn encode_routes() -> String {
    let mut parts: Vec<String> = Vec::new();

    // 未测(0)的延迟不写盘。
    let snapshot = route::nodes_snapshot();
    let nodes: Vec<String> = snapshot
        .iter()
        .map(|n| {
            let hosts: Vec<String> = n.hosts.iter().map(json_of).collect();
            let mut fields: Vec<String> = vec![
                format!("      \"ip\": {}", json_of(&n.ip)),
                format!("      \"hosts\": [{}]", hosts.join(", ")),
            ];
            let ms = n.latency.load(std::sync::atomic::Ordering::Relaxed);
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

    // routes 只记 content 名单。
    let keys = route::content_keys_snapshot();
    if !keys.is_empty() {
        let list: Vec<String> = keys.iter().map(json_of).collect();
        parts.push(format!(
            "  \"routes\": {{\n    \"content\": [{}]\n  }}",
            list.join(", ")
        ));
    }

    // intentTable 写回装载时保存的快照，空表不写键。
    let intents = intent_rows();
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

/// routes.json 写盘互斥锁。
static ROUTES_SAVE_LOCK: Mutex<()> = Mutex::new(());

fn write_routes_file(path: &Path) {
    let _guard = ROUTES_SAVE_LOCK.lock().unwrap_or_else(|p| p.into_inner());
    let data = encode_routes();
    if let Err(e) = crate::base::write_atomic(path, data.as_bytes()) {
        // 写盘失败必须留日志。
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

/// 立即落盘内存表。
pub fn save_routes_now() {
    write_routes_file(&routes_path());
}

/// 装载 routes.json：路由表进解析器，分诊表快照留给主程序取走安装。
pub fn load(data_dir: &Path, log: Option<LogFn>) -> Result<(), String> {
    *lock(&SERIAL_DIR) = Some(data_dir.to_path_buf());
    *lock(&SERIAL_LOG) = log;
    let path = routes_path();
    let raw = std::fs::read_to_string(&path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            "文件不存在".to_string()
        } else {
            format!("读取失败({e})")
        }
    })?;
    let parsed = parse_routes(&raw);
    if !parsed.errors.is_empty() {
        return Err(parsed.errors.join("；"));
    }
    let TopoDoc {
        ips,
        content,
        intent_table,
    } = parsed.doc;
    let nodes: Vec<route::IpNode> = ips.into_iter().map(node_from_valid).collect();
    route::install(nodes, content);
    *lock(&INTENTS) = intent_table;
    Ok(())
}

/// 装载时解析出的分诊表快照，主程序取走装进总机分诊模块。
pub(crate) fn intent_rows() -> Vec<IntentRow> {
    lock(&INTENTS).clone()
}

fn node_from_valid(spec: route::IpSpec) -> route::IpNode {
    route::IpNode {
        ip: spec.ip,
        hosts: spec.hosts,
        latency: AtomicU64::new(spec.latency.unwrap_or(0)),
        ech: spec.ech,
    }
}

/// 测试专用：转换 IpSpec。
#[cfg(test)]
pub(crate) fn build_node(spec: route::IpSpec) -> route::IpNode {
    node_from_valid(spec)
}

/// 测试专用：装载种子路由表（含分诊表快照；总机分诊表由调用方自行安装）。
#[cfg(test)]
pub(crate) fn install_seed_routes() {
    let seeds = seed_db();
    let nodes: Vec<route::IpNode> = seeds.ips.iter().cloned().map(build_node).collect();
    route::install(nodes, seeds.content);
    *lock(&INTENTS) = seeds.intent_table;
}

#[cfg(test)]
#[path = "../tests/resolver/store.rs"]
mod tests;
