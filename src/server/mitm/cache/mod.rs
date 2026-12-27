//! 缓存层封面：单文件 SQLite 缓存库（cache.db）+ 内容资格表 + 缓存门准入；子文件 cache_db/take/store/fetch/manage。
//! 调用方向只有一条：总机 → 取(take) → 存(store) → 拉取器(fetch) → 通道池/上游；管无常驻任务，过期与清扫按需唤起。

pub(crate) mod cache_db;
pub(in crate::server::mitm) mod manage;
pub(in crate::server::mitm) mod take;
pub(crate) mod store;
pub(in crate::server::mitm) mod fetch;

// 内容资格表：哪些请求算"内容类"，该进缓存这扇门

/// 缓存门准入：GET、不带 Range、不带 no-cache（强刷必须绕过缓存）。
pub(in crate::server::mitm) fn gate_open(method: &http::Method, headers: &http::HeaderMap) -> bool {
    method == http::Method::GET
        && !headers.contains_key("range")
        && !headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .map(|c| c.to_ascii_lowercase().contains("no-cache"))
            .unwrap_or(false)
}

// 缓存实例

/// 启动缓存库（root 即 .cache/ 目录），不 spawn 任何异步任务；过期/清扫仍在请求路径按需唤起。
pub(crate) fn init(root: std::path::PathBuf, log: crate::util::LogFn) {
    cache_db::init(&root, log);
}

/// 正常退出：排空写队列、刷完访问时间、WAL checkpoint 并关闭缓存库。
pub(crate) fn shutdown() {
    cache_db::shutdown();
}

#[cfg(test)]
#[path = "../../../tests/tmpdir.rs"]
pub(crate) mod tmpdir;

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/gate_tests.rs"]
mod gate_tests;