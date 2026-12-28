//! 路由表：由 ips 节点与 content 名单派生出路由行。

use crate::util::lock;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// `ips` 配置项：IP 及其路由键。
#[derive(Debug, Clone, Deserialize)]
pub struct IpSpec {
    #[serde(default)]
    pub ip: String,
    /// 本节点服务的路由键。
    #[serde(default)]
    pub hosts: Vec<String>,
    /// 拨号实测毫秒，0 表示未测。
    #[serde(default)]
    pub latency: Option<u64>,
    /// ECH 钥匙铺域名，有值即走双信封拨号。
    #[serde(default)]
    pub ech: Option<String>,
}

/// 运行时节点。
#[derive(Debug)]
pub struct IpNode {
    pub ip: String,
    /// 服务的路由键。
    pub hosts: Vec<String>,
    /// 拨号实测毫秒，原子更新。
    pub latency: AtomicU64,
    /// ECH 钥匙铺域名。
    pub ech: Option<String>,
}

impl Clone for IpNode {
    fn clone(&self) -> Self {
        Self {
            ip: self.ip.clone(),
            hosts: self.hosts.clone(),
            latency: AtomicU64::new(self.latency.load(Ordering::Relaxed)),
            ech: self.ech.clone(),
        }
    }
}

/// 拨号候选：IP 与实测毫秒。
#[derive(Clone, Debug)]
pub struct NodeIp {
    pub ip: String,
    /// 实测毫秒，0 表示未测。
    pub latency: u64,
    /// ECH 钥匙铺域名。
    pub ech: Option<String>,
}

/// 拆分 `domain(ex,other)` 为裸键与排除项，排除项支持前导或尾随 `*`。
pub(crate) fn split_rule(raw: &str) -> (String, Vec<String>) {
    let raw = raw.trim().trim_end_matches('.');
    let (base, inside) = match raw.find('(') {
        Some(i) => (&raw[..i], Some(&raw[i + 1..])),
        None => (raw, None),
    };
    let base = base.trim().to_ascii_lowercase();
    let excludes = match inside {
        None => Vec::new(),
        Some(rest) => rest
            .trim()
            .trim_end_matches(')')
            .split(',')
            .map(|s| s.trim().trim_end_matches('.').trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect(),
    };
    (base, excludes)
}

/// 校验路由键语法，不改写原文。
pub(crate) fn validate_key(raw: &str) -> Result<(), String> {
    let (key, excludes) = split_rule(raw);
    RouteRow::build(key, false, excludes)?;
    Ok(())
}

/// 判断 host 紧邻子域是否命中排除列表。
fn excluded_by(excludes: &[String], host_lower: &str, bare: &str) -> bool {
    if excludes.is_empty() {
        return false;
    }
    let suffix = format!(".{bare}");
    let Some(prefix) = host_lower.strip_suffix(&suffix) else {
        return false;
    };
    let first = prefix.rsplit('.').next().unwrap_or("");
    if first.is_empty() {
        return false;
    }
    excludes.iter().any(|e| {
        if let Some(rest) = e.strip_prefix('*') {
            // 前导 * 后缀匹配
            !rest.is_empty() && first.ends_with(rest)
        } else if let Some(rest) = e.strip_suffix('*') {
            // 尾随 * 前缀匹配
            !rest.is_empty() && first.starts_with(rest)
        } else {
            first == e
        }
    })
}

/// 按规则原文判断 host 是否命中，含括号排除。
pub(crate) fn rule_matches_host(raw: &str, host: &str) -> bool {
    let (key, excludes) = split_rule(raw);
    let Ok(row) = RouteRow::build(key, false, excludes) else {
        return false;
    };
    row.hits(&host.to_ascii_lowercase())
}

/// 路由行：裸键精确匹配，`*.` 匹配子域并应用排除项。
pub struct RouteRow {
    /// 裸键（保留 `*.`），raw_rule 为原文。
    pub key: String,
    /// 内容域标记，由 content 名单决定。
    pub content: bool,
    /// 去通配后的全小写裸域名。
    bare: String,
    /// 是否匹配子域。
    sub_only: bool,
    /// 括号排除的子域标签。
    excludes: Vec<String>,
}

impl RouteRow {
    /// 测试构造：从规则原文解析。
    #[cfg(test)]
    pub fn new(raw: &str, content: bool) -> Result<Self, String> {
        let (key, excludes) = split_rule(raw);
        Self::build(key, content, excludes)
    }

    /// 由已分离的裸键和排除项构造。
    fn build(key: String, content: bool, excludes: Vec<String>) -> Result<Self, String> {
        let lower = key.to_ascii_lowercase();
        let (sub_only, bare) = match lower.strip_prefix("*.") {
            Some(rest) => (true, rest.to_string()),
            None => (false, lower),
        };
        if bare.is_empty() {
            return Err(format!("key {key:?} 缺域名"));
        }
        if bare.contains('*') {
            return Err(format!("key {key:?} 只允许开头一个 `*.`"));
        }
        if !bare
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return Err(format!(
                "key {key:?} 含非法字符（域名只允许字母数字 . - _）"
            ));
        }
        if !bare.contains('.') || bare.starts_with('.') {
            return Err(format!("key {key:?} 不像域名（至少一个点）"));
        }
        Ok(Self {
            key,
            content,
            bare,
            sub_only,
            excludes,
        })
    }

    /// 判断 host 是否命中本行。
    #[inline]
    fn hits(&self, host_lower: &str) -> bool {
        if self.sub_only {
            // 通配只认点分隔的子域，且不在排除列。
            if host_lower.len() <= self.bare.len()
                || !host_lower.ends_with(&self.bare)
                || host_lower.as_bytes()[host_lower.len() - self.bare.len() - 1] != b'.'
            {
                return false;
            }
            !excluded_by(&self.excludes, host_lower, &self.bare)
        } else {
            // 裸键只认精确相等。
            host_lower == self.bare
        }
    }
}

/// content 规则：裸键、裸域与排除项。
struct ContentRule {
    key: String,
    bare: String,
    excludes: Vec<String>,
}

/// 判断裸键是否落在 content 规则内。
fn row_in_content(key: &str, rules: &[ContentRule]) -> bool {
    rules.iter().any(|r| {
        if key == r.key || key == r.bare {
            return true;
        }
        // 此时只可能是子域命中。
        let hit = key.len() > r.bare.len()
            && key.ends_with(&r.bare)
            && key.as_bytes()[key.len() - r.bare.len() - 1] == b'.';
        hit && !excluded_by(&r.excludes, key, &r.bare)
    })
}

/// 派生路由行：合并节点 hosts 与 content 名单，坏键跳过。
fn derive_rows(nodes: &[IpNode], content_keys: &[String]) -> Vec<RouteRow> {
    let rules: Vec<ContentRule> = content_keys
        .iter()
        .map(|raw| {
            let (key, excludes) = split_rule(raw);
            let lower = key.to_ascii_lowercase();
            let bare = lower.strip_prefix("*.").unwrap_or(&lower).to_string();
            ContentRule { key, bare, excludes }
        })
        .collect();

    struct Acc {
        key: String,
        excludes: Vec<String>,
    }
    let mut acc: Vec<Acc> = Vec::new();
    let mut add = |raw: &str| {
        let (key, excludes) = split_rule(raw);
        if let Some(a) = acc.iter_mut().find(|a| a.key == key) {
            for e in excludes {
                if !a.excludes.contains(&e) {
                    a.excludes.push(e);
                }
            }
        } else {
            acc.push(Acc { key, excludes });
        }
    };
    for n in nodes {
        for k in &n.hosts {
            add(k);
        }
    }
    for r in &rules {
        add(&r.key);
    }
    acc.into_iter()
        .filter_map(|a| {
            let content = row_in_content(&a.key, &rules);
            RouteRow::build(a.key, content, a.excludes).ok()
        })
        .collect()
}

/// 路由表与反向索引。
struct Topology {
    rows: Vec<RouteRow>,
    nodes: Vec<IpNode>,
    /// 路由键到节点下标的索引。
    host_index: HashMap<String, Vec<usize>>,
    /// content 名单原文，落盘原样写回。
    content_raw: Vec<String>,
}

impl Topology {
    fn build(rows: Vec<RouteRow>, nodes: Vec<IpNode>, content_raw: Vec<String>) -> Self {
        let mut host_index: HashMap<String, Vec<usize>> = HashMap::new();
        for (i, n) in nodes.iter().enumerate() {
            for k in &n.hosts {
                // 括号写法归一到裸键。
                host_index.entry(split_rule(k).0).or_default().push(i);
            }
        }
        Self {
            rows,
            nodes,
            host_index,
            content_raw,
        }
    }
}

static TABLE: Mutex<Option<Arc<Topology>>> = Mutex::new(None);

/// 装载路由表并派生路由行。
pub fn install(nodes: Vec<IpNode>, content_keys: Vec<String>) {
    let content_raw = content_keys.clone();
    let topo = Arc::new(Topology::build(
        derive_rows(&nodes, &content_keys),
        nodes,
        content_raw,
    ));
    *lock(&TABLE) = Some(topo);
}

/// 测试专用：装入指定路由行。
#[cfg(test)]
pub(crate) fn install_test(rows: Vec<RouteRow>, nodes: Vec<IpNode>) {
    let topo = Arc::new(Topology::build(rows, nodes, Vec::new()));
    *lock(&TABLE) = Some(topo);
}

/// 查找命中的路由行。
pub struct Hit {
    topo: Arc<Topology>,
    idx: usize,
}

impl std::ops::Deref for Hit {
    type Target = RouteRow;
    fn deref(&self) -> &RouteRow {
        &self.topo.rows[self.idx]
    }
}

/// 在拓扑快照中查找 host 命中的路由行。
fn find_row(topo: &Topology, host: &str) -> Option<usize> {
    let lower = host.to_ascii_lowercase();
    topo.rows.iter().position(|r| r.hits(&lower))
}

pub fn route_for(host: &str) -> Option<Hit> {
    let topo = lock(&TABLE).as_ref()?.clone();
    let idx = find_row(&topo, host)?;
    Some(Hit { topo, idx })
}

/// 展开并去重节点 IP。
fn collect_nodes<'a>(it: impl Iterator<Item = &'a IpNode>) -> Vec<NodeIp> {
    let mut out: Vec<NodeIp> = Vec::new();
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for node in it {
        if !seen.insert(node.ip.as_str()) {
            continue;
        }
        out.push(NodeIp {
            ip: node.ip.clone(),
            latency: node.latency.load(Ordering::Relaxed),
            ech: node.ech.clone(),
        });
    }
    out
}

/// 查询 host 的候选 IP，None 表示不在表。
pub fn dial_targets(host: &str) -> Option<Vec<NodeIp>> {
    let topo = lock(&TABLE).as_ref()?.clone();
    let row_idx = find_row(&topo, host)?;
    let key = &topo.rows[row_idx].key;
    let nodes = topo
        .host_index
        .get(key)
        .into_iter()
        .flatten()
        .map(|&ni| &topo.nodes[ni]);
    Some(collect_nodes(nodes))
}

/// 反查 IP 声明的全部路由键。
pub fn hosts_of_ip(ip: &str) -> Option<Vec<String>> {
    let topo = lock(&TABLE).as_ref()?.clone();
    let node = topo.nodes.iter().find(|n| n.ip == ip)?;
    Some(node.hosts.clone())
}

/// 写入实测延迟，0 表示未测。
pub fn set_latency(ip: &str, ms: u64) {
    let topo = match lock(&TABLE).as_ref() {
        Some(t) => t.clone(),
        None => return,
    };
    let Some(i) = topo.nodes.iter().position(|n| n.ip == ip) else {
        return;
    };
    topo.nodes[i].latency.store(ms, Ordering::Relaxed);
}

/// 返回测速目标 IP 列表。
pub fn probe_targets() -> Vec<NodeIp> {
    let topo = match lock(&TABLE).as_ref() {
        Some(t) => t.clone(),
        None => return Vec::new(),
    };
    collect_nodes(topo.nodes.iter())
}

/// 判断域名是否受管。
pub fn is_managed(host: &str) -> bool {
    route_for(host).is_some()
}

pub fn is_content(host: &str) -> bool {
    route_for(host).is_some_and(|r| r.content)
}

/// 返回需记录游标的串发域主键。
pub fn cursor_keys() -> Vec<String> {
    let g = lock(&TABLE);
    let Some(t) = g.as_ref() else {
        return Vec::new();
    };
    t.rows
        .iter()
        .filter(|r| !r.content)
        .map(|r| r.key.clone())
        .collect()
}

/// PAC 使用的代理域名名单。
pub fn pac_lists() -> Vec<String> {
    let g = lock(&TABLE);
    let Some(t) = g.as_ref() else {
        return Vec::new();
    };
    let mut proxy = Vec::new();
    for r in t.rows.iter() {
        if !proxy.contains(&r.bare) {
            proxy.push(r.bare.clone());
        }
    }
    proxy
}

/// 返回 content 名单快照，原样写回。
pub fn content_keys_snapshot() -> Vec<String> {
    let g = lock(&TABLE);
    let Some(t) = g.as_ref() else {
        return Vec::new();
    };
    t.content_raw.clone()
}

/// 返回节点侧快照。
pub fn nodes_snapshot() -> Vec<IpNode> {
    let g = lock(&TABLE);
    let Some(t) = g.as_ref() else {
        return Vec::new();
    };
    t.nodes.clone()
}

pub fn route_count() -> usize {
    lock(&TABLE).as_ref().map_or(0, |t| t.rows.len())
}

/// 去重后的具体 IP 总数。
pub fn ip_count() -> usize {
    lock(&TABLE).as_ref().map_or(0, |t| {
        t.nodes
            .iter()
            .map(|n| n.ip.as_str())
            .collect::<std::collections::HashSet<_>>()
            .len()
    })
}

#[cfg(test)]
#[path = "../tests/pool/route.rs"]
mod tests;
