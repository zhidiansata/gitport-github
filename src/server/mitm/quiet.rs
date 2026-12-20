//! 样板日志降噪：隧道/首包 Range 等每请求重复的行同 host 只留首条；
//! 复用连接的成功/失败记账按每 host 60s 窗口聚合成一行（同一张表，键带 tag 区分）。

use crate::server::upstream::ERR_BUDGET_TIMEOUT;
use crate::util::LogFn;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

fn seen() -> &'static Mutex<HashSet<String>> {
    static S: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(HashSet::new()))
}

/// 每 host 60s 日志窗口：次数 / 附加计数（成功=毫秒和，失败=超时数）/ 窗口起点 / 最近 IP / 最近文案。
struct Win {
    n: u64,
    sum: u64,
    since: Instant,
    last_ip: String,
    last_text: String,
}

impl Win {
    fn start() -> Self {
        Self {
            n: 0,
            sum: 0,
            since: Instant::now(),
            last_ip: String::new(),
            last_text: String::new(),
        }
    }
}

fn windows() -> &'static Mutex<HashMap<String, Win>> {
    static W: OnceLock<Mutex<HashMap<String, Win>>> = OnceLock::new();
    W.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 样板是否首现；表满整盘清空（纯日志用途）。
pub(crate) fn first_time(tag: &str, host: &str) -> bool {
    let mut g = seen().lock().unwrap();
    if g.len() >= 512 {
        g.clear();
    }
    g.insert(format!("{tag}\u{1}{host}"))
}

/// 复用记账共用骨架：表满清空 → 取/建本 host 窗口 → 计数 + 记最近 IP → 交给调用方补差异。
fn with_window(key: String, ip: &str, f: impl FnOnce(&mut Win)) {
    let mut g = windows().lock().unwrap();
    if g.len() >= 128 {
        g.clear();
    }
    let e = g.entry(key).or_insert_with(Win::start);
    e.n += 1;
    e.last_ip = ip.to_string();
    f(e);
}

/// 复用连接成功记账：每 host 每 60s 汇总一行（含最近 IP）。
pub(super) fn note_reuse(log: &LogFn, host: &str, ip: &str, ms: u64) {
    with_window(format!("ok\u{1}{host}"), ip, |e| {
        e.sum += ms;
        if e.since.elapsed() >= Duration::from_secs(60) {
            let last = e.last_ip.clone();
            (log)(&format!(
                "[上游] {host} 复用连接 {} 次, 均 {}ms, 最近 {last}",
                e.n,
                e.sum / e.n
            ));
            e.n = 0;
            e.sum = 0;
            e.since = Instant::now();
        }
    });
}

/// 复用失败分断链（连接已没）与超时（对端不答，烧满预算）；不可混为一谈。
pub(super) fn reuse_failure_text(why: &str, budget: Duration) -> String {
    if why == ERR_BUDGET_TIMEOUT {
        format!("响应超时({}s) 放弃复用", budget.as_secs())
    } else {
        format!("连接已断({why})")
    }
}

/// 复用失败记账：首条立刻留痕，之后每 60s 汇总一行（次数/超时/断开/最近 IP）。
pub(super) fn note_reuse_failure(log: &LogFn, host: &str, ip: &str, why: &str, budget: Duration) {
    let timeout = why == ERR_BUDGET_TIMEOUT;
    let text = reuse_failure_text(why, budget);
    with_window(format!("fail\u{1}{host}"), ip, |e| {
        if timeout {
            e.sum += 1;
        }
        e.last_text = text.clone();
        if e.n == 1 {
            (log)(&format!("[MITM] {host} 复用失败({text}), IP {ip}, 重新建连"));
            return;
        }
        if e.since.elapsed() >= Duration::from_secs(60) {
            let (n, t, last_ip, last_text) = (e.n, e.sum, e.last_ip.clone(), e.last_text.clone());
            (log)(&format!(
                "[MITM] {host} 60s 内复用失败 {n} 次(超时 {t} / 断开 {}), 最近: {last_text}, IP {last_ip}",
                n - t
            ));
            e.n = 0;
            e.sum = 0;
            e.since = Instant::now();
        }
    });
}
