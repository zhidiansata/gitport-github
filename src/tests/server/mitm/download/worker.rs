//! 来源排序与 ECT 回归测试。

use super::*;

const BIG: u64 = 9_000_000; // 远大于 3s 内能下完的量：没下完
const REMAIN: u64 = 3_000_000;
const NOW: u64 = 3_000;

fn near(a: f64, b: f64, tol: f64) -> bool {
    (a - b).abs() <= tol
}

#[test]
fn ect_uses_regression_slope() {
    // A 稳定 300KB/s，预计 10s。
    let mut a = Vec::new();
    let mut b = 0;
    for k in 1..=60u64 {
        b += 15_000;
        a.push((k * 50, b));
    }
    let e = ect(&a, BIG, REMAIN, NOW).unwrap();
    assert!(near(e.slope, 300.0, 1e-6) && near(e.ms, 10_000.0, 1e-3));

    // B 慢启动后稳定 250KB/s。
    let mut slow_start = Vec::new();
    let mut bytes = 0;
    for k in 1..=60u64 {
        bytes += 8_333;
        slow_start.push((1000 + k * (2000 / 60), bytes));
    }
    let e = ect(&slow_start, BIG, REMAIN, NOW).unwrap();
    assert!(e.ms > 10_000.0 && e.ms < 15_000.0);

    // C 先快后停，平点拉低斜率。
    let mut burst = Vec::new();
    let mut bytes = 0;
    for k in 1..=25u64 {
        bytes += 16_000;
        burst.push((k * 8, bytes));
    }
    let stalled = ect(&burst, BIG, REMAIN, NOW).unwrap();
    assert!(stalled.ms > 20_000.0);
    // 已下完则不补平点。
    let done = ect(&burst, 400_000, REMAIN, NOW).unwrap();
    assert!(near(done.slope, 2000.0, 1e-6) && near(done.ms, 1_500.0, 1e-3));

    // D 提前下完，预计 2.4s。
    let mut early = Vec::new();
    let mut bytes = 0;
    for k in 1..=25u64 {
        bytes += 20_000;
        early.push((k * 16, bytes));
    }
    let e = ect(&early, 500_000, REMAIN, NOW).unwrap();
    assert!(near(e.ms, 2_400.0, 1e-3));

    // E 单帧有 ECT 但很慢。
    let one = ect(&[(600, 16_384)], BIG, REMAIN, NOW).unwrap();
    assert!(one.ms > 500_000.0);

    // F 无帧则无 ECT。
    assert!(ect(&[], BIG, REMAIN, NOW).is_none());
    assert!(ect(&[(100, 0)], BIG, REMAIN, NOW).is_none());
}

/// URL host 解析保留端口，空 authority 拒绝。
#[test]
fn host_of_variants() {
    assert_eq!(host_of("https://a.example:8443/x/y").as_deref(), Some("a.example:8443"));
    assert_eq!(host_of("http://cdn.example").as_deref(), Some("cdn.example"));
    assert_eq!(host_of("a.example/path").as_deref(), Some("a.example"));
    assert_eq!(host_of("https:///path"), None);
    assert_eq!(host_of(""), None);
}

/// 按预计剩余耗时升序返回有效来源。
#[test]
fn source_order_sorts_by_ect_and_skips_untimed() {
    let fast = Arc::new(Source::new("fast".into(), "https://fast.example/f".into(), true));
    fast.points.lock().unwrap().extend([(50, 15_000), (100, 30_000)]); // 300KB/s
    let slow = Arc::new(Source::new("slow".into(), "https://slow.example/s".into(), true));
    slow.points.lock().unwrap().extend([(50, 1_500), (100, 3_000)]); // 30KB/s
    let no_frames = Arc::new(Source::new("none".into(), "https://none.example/n".into(), true));
    let no_span = Arc::new(Source::new("nospan".into(), "https://nospan.example/n".into(), true));
    no_span.points.lock().unwrap().push((50, 15_000));

    let sources = vec![slow.clone(), no_frames, fast.clone(), no_span];
    let spans = vec![
        Some(Span { start: 0, end: BIG }),
        Some(Span { start: 0, end: BIG }),
        Some(Span { start: 0, end: BIG }),
        None,
    ];
    let order = source_order(&sources, &spans, REMAIN, NOW);
    assert_eq!(order.len(), 2, "无帧/无 span 的来源不得进入排序");
    assert_eq!(order[0].0, 2, "最快的来源（索引 2）应排第一");
    assert_eq!(order[1].0, 0, "较慢的来源（索引 0）应排第二");
    assert!(order[0].1.ms < order[1].1.ms);
}
