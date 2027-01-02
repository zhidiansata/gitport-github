//! IP 串发测速：按解析器给的纯 IP 列表逐个拨号，返回整份结果列表并统一落盘。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use super::hands as dial;
use super::clear_cursors;
use crate::base::{lock, LogFn};
use crate::resolver;

pub static PROBE_RUNNING: AtomicBool = AtomicBool::new(false);

static REPORT: Mutex<Option<String>> = Mutex::new(None);

/// 单个 IP 的测速结果：Some(实测毫秒) 或 None(不通)。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbeResult {
    pub ip: String,
    pub latency_ms: Option<u64>,
}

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

/// 机器人测速：只认 IP，串行拨号，每轮立即断开，最后一次性返回整份结果列表。
pub async fn probe_serial_ips(ips: &[String], log: &LogFn) -> Vec<ProbeResult> {
    let mut results = Vec::with_capacity(ips.len());
    for ip in ips {
        match dial::dial_one_timed(ip).await {
            Ok((conn, ms, queued_ms)) => {
                drop(conn); // 测完立即物理断开再拨下一个
                if queued_ms >= 50 {
                    (log)(&format!(
                        "[IP 测速] {ip} 闸门排队 {queued_ms}ms(不计入延迟)"
                    ));
                }
                results.push(ProbeResult {
                    ip: ip.clone(),
                    latency_ms: Some(ms),
                });
                (log)(&format!("[IP 测速] {ip} 通，{ms}ms"));
            }
            Err(e) => {
                results.push(ProbeResult {
                    ip: ip.clone(),
                    latency_ms: None,
                });
                (log)(&format!("[IP 测速] {ip} 不通（{e}）"));
            }
        }
    }
    results
}

/// 串发测速并落盘延迟，调用前须持有测速权。
pub async fn probe_serial_domains(log: &LogFn) -> String {
    let targets = resolver::probe_targets();
    if targets.is_empty() {
        return "路由表未装载或没有可测 IP".into();
    }
    (log)(&format!("[IP 测速] 开始：{} 个 IP", targets.len()));
    let results = probe_serial_ips(&targets, log).await;
    let batch: Vec<(String, Option<u64>)> = results
        .iter()
        .map(|r| (r.ip.clone(), r.latency_ms))
        .collect();
    resolver::apply_probe_results(&batch);
    save_results();
    let ok = results.iter().filter(|r| r.latency_ms.is_some()).count();
    let fail = results.len() - ok;
    let summary = format!(
        "完成：{ok} 通 / {fail} 不通（失败清零沉底，不写延迟键）；latency 已写 routes.json，游标已清空"
    );
    (log)(&format!("[IP 测速] {summary}"));
    let rows: Vec<String> = results
        .iter()
        .map(|r| match r.latency_ms {
            Some(ms) => format!("{} 通，{}ms", r.ip, ms),
            None => format!("{} 不通", r.ip),
        })
        .collect();
    format!(
        "IP 串发测速报告（{} 个 IP）\n{}\n{summary}",
        targets.len(),
        rows.join("\n")
    )
}

/// 延迟写回 routes.json 并清空游标。
fn save_results() {
    clear_cursors(); // 先清内存表，否则下次拨号又写回磁盘
    resolver::save_routes_now();
}

#[cfg(test)]
#[path = "../tests/robot/probe.rs"]
mod tests;
