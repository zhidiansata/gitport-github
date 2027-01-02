//! 独立路由解析器：路由表、routes.json 存取、系统 DNS、DoH 三个来源。
//! 不引用机器人、服务层与设置模块；不持有游标。

mod dns;
mod route;
mod store;

pub use dns::invalidate as invalidate_ech;
pub use route::{
    apply_probe_results, candidates, cursor_keys, ech_in_route, hosts_of_ip, ip_count, is_managed,
    pac_lists, probe_targets, report_bad, route_count, route_info, route_ip_count, rule_matches_host,
    Candidate, RouteInfo,
};
#[cfg(test)]
pub use route::set_latency;
#[allow(unused_imports)]
pub use route::NodeIp;
#[cfg(test)]
pub use route::is_content;
pub use store::{load, save_routes_now};

pub(crate) use dns::{ech, system};
pub(crate) use store::intent_rows;

/// 主程序装载时使用的分诊表行类型。
pub(crate) use store::IntentRow;

#[cfg(test)]
pub(crate) use route::{candidate_calls, dial_targets_raw, reset_candidate_calls};

#[cfg(test)]
pub(crate) use store::{
    build_node, encode_routes, install_seed_routes, parse_routes, seed_db,
};
#[cfg(test)]
pub(crate) use route::{install, install_test, route_for, IpNode, IpSpec};
