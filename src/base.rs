//! 基础工具：配置常量、日志回调、锁与原子写盘。

use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// 默认端口（-port / -webui 可覆盖）。
const DEFAULT_PORT: u16 = 7810;
const WEBUI_PORT: u16 = 7811;

static PROXY_PORT: AtomicU16 = AtomicU16::new(DEFAULT_PORT);
static UI_PORT: AtomicU16 = AtomicU16::new(WEBUI_PORT);

pub fn proxy_port() -> u16 {
    PROXY_PORT.load(Ordering::Relaxed)
}

pub fn set_proxy_port(p: u16) {
    PROXY_PORT.store(p, Ordering::Relaxed);
}

pub fn webui_port() -> u16 {
    UI_PORT.load(Ordering::Relaxed)
}

pub fn set_webui_port(p: u16) {
    UI_PORT.store(p, Ordering::Relaxed);
}

pub const HEAD_TIMEOUT_SECS: u64 = 30;
/// 拨号上限：TCP/TLS 各 1.5s，只割慢镜像。
pub const TCP_CONNECT_TIMEOUT_MS: u64 = 1500;
pub const TLS_HANDSHAKE_TIMEOUT_MS: u64 = 1500;
/// h2 SETTINGS 握手限时：防对端装死永久持有 per-host 拨号锁。
pub const H2_HANDSHAKE_TIMEOUT_SECS: u64 = 5;

/// 闲置（无在途流）超 20s 即焚通道；无探活机制。
pub const CONN_IDLE_RETIRE_SECS: u64 = 20;
/// CONNECT 隧道首字节看门狗 8s：超时判死掐断隧道。
pub const TUNNEL_FIRST_BYTE_TIMEOUT_SECS: u64 = 8;
/// 透明隧道总时长上限 3600s（兜僵死连接）。
pub const TUNNEL_MAX_LIFETIME_SECS: u64 = 3600;
/// 代理并发连接上限：防狂开 CONNECT 拖垮常驻托盘进程。
pub const PROXY_MAX_CONNS: usize = 256;

/// 真实流量拨号总并发闸：防开页面并发打爆自己。
pub const DIAL_GATE_SIZE: usize = 48;
pub const LOG_BUFFER_SIZE: usize = 2000;

pub type LogFn = Arc<dyn Fn(&str) + Send + Sync>;

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 锁中毒时取内层值继续。
pub(crate) fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

static SEQ: AtomicU64 = AtomicU64::new(0);

/// tmp 文件 RAII 守卫：失败删 tmp，成功 rename 后删除落空无害。
struct TmpGuard<'a>(&'a Path);

impl Drop for TmpGuard<'_> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0);
    }
}

pub fn write_atomic(path: &Path, data: &[u8]) -> std::io::Result<()> {
    // tmp 名带进程号+序号，避免并发写者复用同一 tmp。
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_file_name(format!(
        "{}.{}.{}.tmp",
        path.file_name().and_then(|s| s.to_str()).unwrap_or("file"),
        std::process::id(),
        n
    ));
    let mut f = std::fs::File::create(&tmp)?;
    let _guard = TmpGuard(&tmp); // create 成功即接管，早退清 tmp
    f.write_all(data)?;
    f.sync_all()?; // 断电也不留空/半截文件（flush 只到页缓存）
    drop(f);
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
#[path = "tests/base.rs"]
pub(crate) mod tests;
