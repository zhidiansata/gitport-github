//! IP 串发测速：以建连耗时更新延迟并落盘。

//! IP 串发测速：以建连耗时更新延迟并落盘。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use super::hands as dial;
use super::clear_cursors;
use crate::robot::route;
use crate::base::{lock, LogFn};

pub static PROBE_RUNNING: AtomicBool = AtomicBool::new(false);

static REPORT: Mutex<Option<String>> = Mutex::new(None);

pub fn set_probe_report(r: Option<String>) {
    *lock(&REPORT) = r;
}

pub fn probe_report() -> Option<String> {
    lock(&REPORT).clone()
}

/// 测速防重入守卫。
pub struct ProbeGuard;
impl Drop for ProbeGuard {
    fn drop(&mut self) {
        PROBE_RUNNING.store(false, Ordering::SeqCst);
    }
}

/// 尝试开始测速，已有任务时返回 false。
pub fn probe_begin() -> bool {
    !PROBE_RUNNING.swap(true, Ordering::SeqCst)
}

/// 串发测速并落盘延迟，调用前须持有测速权。
pub async fn probe_serial_domains(log: &LogFn) -> String {
    // ECH 节点跳过，避免无 SNI 连接被 Cloudflare 拒绝。
    let all = route::probe_targets();
    let skipped = all.iter().filter(|t| t.ech.is_some()).count();
    let targets: Vec<_> = all.into_iter().filter(|t| t.ech.is_none()).collect();
    if targets.is_empty() {
        return "路由表未装载，无 IP 可测".into();
    }
    (log)(&format!(
        "[IP 测速] 开始：{} 个 IP{}",
        targets.len(),
        if skipped > 0 {
            format!("，跳过 {skipped} 个 ech 节点(无 SNI 探不通)")
        } else {
            String::new()
        }
    ));
    let mut rows = Vec::with_capacity(targets.len());
    let mut ok = 0usize;
    let mut fail = 0usize;
    for t in &targets {
        // 排队时间不计入延迟。
        match dial::dial_one_timed(&t.ip).await {
            Ok((_conn, ms, queued_ms)) => {
                if queued_ms >= 50 {
                    (log)(&format!(
                        "[IP 测速] {} 闸门排队 {queued_ms}ms(不计入延迟)",
                        t.ip
                    ));
                }
                route::set_latency(&t.ip, ms);
                ok += 1;
                let line = format!("{} 通，{}ms", t.ip, ms);
                rows.push(line.clone());
                (log)(&format!("[IP 测速] {line}"));
            }
            Err(e) => {
                route::set_latency(&t.ip, 0);
                fail += 1;
                let line = format!("{} 不通（{e}）", t.ip);
                rows.push(line.clone());
                (log)(&format!("[IP 测速] {line}"));
            }
        }
    }
    save_results();
    let summary = format!("完成：{ok} 通 / {fail} 不通；latency 已写 routes.json，游标已清空");
    (log)(&format!("[IP 测速] {summary}"));
    format!(
        "IP 串发测速报告（{} 个 IP）\n{}\n{summary}",
        targets.len(),
        rows.join("\n")
    )
}

/// 延迟写回 routes.json 并清空游标。
fn save_results() {
    clear_cursors(); // 先清内存表，否则下次拨号又写回磁盘
    crate::robot::route_store::save_routes_now();
    crate::settings::set_last_ips(Vec::new());
}

#[cfg(test)]
#[path = "../tests/robot/probe.rs"]
mod tests;
