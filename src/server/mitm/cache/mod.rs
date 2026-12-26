//! 缓存层封面：缓存实例（根目录）、URL 表、内容资格表、缓存门准入；子文件 entry/take/store/fetch/manage。
//! 调用方向只有一条：总机 → 取(take) → 存(store) → 拉取器(fetch) → 通道池/上游；管无常驻任务，过期与清扫按需唤起。

pub(in crate::server::mitm) mod entry;
pub(in crate::server::mitm) mod index;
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

/// 缓存根目录（.cache/），启动时给定。
static CACHE_ROOT: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// 启动时装根目录，不 spawn 任何任务（过期/清扫都在请求路径上按需唤起，启动期零异步依赖）。
pub(crate) fn init(root: std::path::PathBuf, log: crate::util::LogFn) {
    let _ = CACHE_ROOT.set(root.clone());
    index::init(&root, log.clone());
    log("[缓存] 实例就绪");
}

/// 缓存根目录；测试目录覆盖由 store::STORE_DIR_OVERRIDE 承担，这里不设钩子。
pub(in crate::server::mitm) fn page_cache_dir() -> std::path::PathBuf {
    CACHE_ROOT
        .get()
        .expect("缓存根目录未初始化(启动时应调 cache::init)")
        .clone()
}

#[cfg(test)]
#[path = "../../../tests/tmpdir.rs"]
pub(crate) mod tmpdir;

#[cfg(test)]
#[path = "../../../tests/server/mitm/cache/gate_tests.rs"]
mod gate_tests;
