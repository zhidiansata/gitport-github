//! 来源排序与 ECT 回归钉子。

use super::*;

const BIG: u64 = 9_000_000; // 远大于 3s 内能下完的量：没下完
const REMAIN: u64 = 3_000_000;
const NOW: u64 = 3_000;

fn near(a: f64, b: f64, tol: f64) -> bool {
    (a - b).abs() <= tol
}

#[test]
fn ect_uses_regression_slope() {
    // A 稳定 300KB/s：每 50ms 一帧 15KB → 斜率即速度，拟合度 1，3MB 要 10s
    let mut a = Vec::new();
    let mut b = 0;
    for k in 1..=60u64 {
        b += 15_000;
        a.push((k * 50, b));
    }
    let e = ect(&a, BIG, REMAIN, NOW).unwrap();
    assert!(near(e.slope, 300.0, 1e-6) && near(e.fit, 1.0, 1e-9) && near(e.ms, 10_000.0, 1e-3));

    // B 慢启动：首字节 1s 才到，之后稳定 250KB/s → 接近之后的速度，不像平均法那样摊进启动（平均法 18s）
    let mut slow_start = Vec::new();
    let mut bytes = 0;
    for k in 1..=60u64 {
        bytes += 8_333;
        slow_start.push((1000 + k * (2000 / 60), bytes));
    }
    let e = ect(&slow_start, BIG, REMAIN, NOW).unwrap();
    assert!(e.ms > 10_000.0 && e.ms < 15_000.0);

    // C 先猛后停：0.2s 冲完 400KB 后再不出帧 → 补的平点把斜率拉到 ~90KB/s 量级，
    // 明显慢于稳态；拟合度只作诊断，不再乘进速度（去二次惩罚）。
    let mut burst = Vec::new();
    let mut bytes = 0;
    for k in 1..=25u64 {
        bytes += 16_000;
        burst.push((k * 8, bytes));
    }
    let stalled = ect(&burst, BIG, REMAIN, NOW).unwrap();
    assert!(stalled.fit < 0.25 && stalled.ms > 20_000.0);
    // 同样的帧如果是下完了（片长正好 400KB）：不补平点，时间轴停在 0.2s，速度 2MB/s
    let done = ect(&burst, 400_000, REMAIN, NOW).unwrap();
    assert!(near(done.fit, 1.0, 1e-9) && near(done.ms, 1_500.0, 1e-3));

    // D 提前下完：500KB 一片 0.4s 下完 → 1.25MB/s，3MB 要 2.4s
    let mut early = Vec::new();
    let mut bytes = 0;
    for k in 1..=25u64 {
        bytes += 20_000;
        early.push((k * 16, bytes));
    }
    let e = ect(&early, 500_000, REMAIN, NOW).unwrap();
    assert!(near(e.ms, 2_400.0, 1e-3));

    // E 3s 里只来一帧：有 ECT 但很差（平点把斜率拉到 ~3.9KB/ms → 分钟级）
    let one = ect(&[(600, 16_384)], BIG, REMAIN, NOW).unwrap();
    assert!(one.ms > 500_000.0);

    // F 一帧都没有：没有 ECT
    assert!(ect(&[], BIG, REMAIN, NOW).is_none());
    assert!(ect(&[(100, 0)], BIG, REMAIN, NOW).is_none());
}

/// URL host 解析：去协议、保留端口、空 authority 拒绝。
#[test]
fn host_of_variants() {
    assert_eq!(host_of("https://a.example:8443/x/y").as_deref(), Some("a.example:8443"));
    assert_eq!(host_of("http://cdn.example").as_deref(), Some("cdn.example"));
    assert_eq!(host_of("a.example/path").as_deref(), Some("a.example"));
    assert_eq!(host_of("https:///path"), None);
    assert_eq!(host_of(""), None);
}

/// 来源排序：只收有起跑时间轴且有帧的来源，按预计下完剩余字节耗时升序；缺 span/空 points 的来源不进名单。
#[test]
fn source_order_sorts_by_ect_and_skips_untimed() {
    let fast = Arc::new(Source::new("fast".into(), "https://fast.example/f".into()));
    fast.points.lock().unwrap().extend([(50, 15_000), (100, 30_000)]); // 300KB/s
    let slow = Arc::new(Source::new("slow".into(), "https://slow.example/s".into()));
    slow.points.lock().unwrap().extend([(50, 1_500), (100, 3_000)]); // 30KB/s
    let no_frames = Arc::new(Source::new("none".into(), "https://none.example/n".into()));
    let no_span = Arc::new(Source::new("nospan".into(), "https://nospan.example/n".into()));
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
