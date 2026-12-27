//! 日志降噪钉子：first_time 去重；复用成功/失败按 host 60s 窗口聚合，首条失败立即留痕，窗口到期输出统计并清零重开。

use super::*;
use std::sync::Arc;

fn capture() -> (LogFn, Arc<Mutex<Vec<String>>>) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let log: LogFn = Arc::new(move |s: &str| sink.lock().unwrap().push(s.to_string()));
    (log, lines)
}

fn expire_since(key: &str) {
    let mut g = windows().lock().unwrap();
    let e = g.get_mut(key).expect("窗口应已建");
    e.since = Instant::now() - Duration::from_secs(61);
}

#[test]
fn first_time_is_per_tag_and_host() {
    let tag = "ut-first-time";
    assert!(first_time(tag, "a.example"), "首次应放行");
    assert!(!first_time(tag, "a.example"), "同 tag 同 host 第二次应抑制");
    assert!(first_time(tag, "b.example"), "不同 host 应独立");
    assert!(first_time("ut-other-tag", "a.example"), "不同 tag 应独立");
}

/// 复用成功：窗口内静默累计，满 60s 后下一次记账输出次数/均耗时/最近 IP，并清零重新计数。
#[test]
fn reuse_success_aggregates_per_window() {
    let (log, lines) = capture();
    let host = "ut-reuse-ok.example";
    note_reuse(&log, host, "1.1.1.1", 100);
    note_reuse(&log, host, "1.1.1.2", 200);
    assert!(lines.lock().unwrap().is_empty(), "60s 窗口内不应逐条打日志");

    expire_since(&format!("ok\u{1}{host}"));
    note_reuse(&log, host, "1.1.1.3", 300);
    {
        let got = lines.lock().unwrap();
        assert_eq!(got.len(), 1, "窗口到期应只输出一行汇总: {got:?}");
        assert_eq!(
            got[0],
            format!("[上游] {host} 复用连接 3 次, 均 200ms, 最近 1.1.1.3")
        );
    }

    // 汇总后 n/sum 清零：下一次从 1 次重新累计，不把上个窗口算进去。
    note_reuse(&log, host, "1.1.1.4", 50);
    assert_eq!(lines.lock().unwrap().len(), 1, "新窗口未满 60s 仍应静默");
    expire_since(&format!("ok\u{1}{host}"));
    note_reuse(&log, host, "1.1.1.5", 60);
    let got = lines.lock().unwrap();
    assert_eq!(
        got.last().unwrap(),
        &format!("[上游] {host} 复用连接 2 次, 均 55ms, 最近 1.1.1.5")
    );
}

/// 复用失败：首条立即留痕；60s 内累计不刷屏；到期输出超时/断开分类计数并清零重开。
#[test]
fn reuse_failure_first_immediate_then_aggregates() {
    let (log, lines) = capture();
    let host = "ut-reuse-fail.example";
    let budget = Duration::from_secs(5);
    note_reuse_failure(&log, host, "2.2.2.1", ERR_BUDGET_TIMEOUT, budget);
    {
        let got = lines.lock().unwrap();
        assert_eq!(got.len(), 1, "首条失败必须立即留痕: {got:?}");
        assert!(got[0].contains("响应超时(5s) 放弃复用"), "实际: {}", got[0]);
        assert!(got[0].contains("重新建连"), "实际: {}", got[0]);
    }

    note_reuse_failure(&log, host, "2.2.2.1", "connection reset", budget);
    assert_eq!(lines.lock().unwrap().len(), 1, "60s 窗口内不应逐条刷屏");

    expire_since(&format!("fail\u{1}{host}"));
    note_reuse_failure(&log, host, "2.2.2.2", ERR_BUDGET_TIMEOUT, budget);
    {
        let got = lines.lock().unwrap();
        assert_eq!(got.len(), 2, "到期应输出一行汇总: {got:?}");
        assert!(got[1].contains("60s 内复用失败 3 次(超时 2 / 断开 1)"), "实际: {}", got[1]);
        assert!(got[1].contains("最近: 响应超时(5s) 放弃复用"), "实际: {}", got[1]);
        assert!(got[1].contains("IP 2.2.2.2"), "实际: {}", got[1]);
    }

    // 清零后下一次又算新窗口首条：必须立刻输出，而不是等 60s。
    note_reuse_failure(&log, host, "2.2.2.3", "eof", budget);
    {
        let got = lines.lock().unwrap();
        assert_eq!(got.len(), 3, "新窗口首条应立刻留痕: {got:?}");
        assert!(got[2].contains("连接已断(eof)"), "实际: {}", got[2]);
    }
}