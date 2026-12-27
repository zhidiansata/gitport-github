//! 下载任务与分片纯函数钉子。

use super::*;

#[test]
fn cut_even_and_gaps() {
    let spans = cut_even_spans(0, 24, 10);
    assert_eq!(spans.len(), 10);
    assert_eq!(spans[0], Span { start: 0, end: 3 });
    assert_eq!(spans[9], Span { start: 22, end: 24 });
    assert_eq!(spans.windows(2).all(|w| w[0].end == w[1].start), true);

    let gaps = vec![Span { start: 10, end: 20 }, Span { start: 30, end: 35 }];
    let got = gaps_even_spans(gaps, 5);
    assert_eq!(got.iter().map(|s| s.end - s.start).sum::<u64>(), 15);
}

/// 单任务闸门：进行中第二次 start 必须被拒；复位后放行（真实占位由 start/run 负责）。
#[tokio::test]
async fn second_start_rejected_while_running() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    RUNNING.store(true, Ordering::SeqCst);
    let err = start("https://x/y".into(), false, std::sync::Arc::new(|_| {}))
        .err()
        .expect("进行中应被拒");
    assert!(err.contains("已有下载任务进行中"), "实际: {err}");
    RUNNING.store(false, Ordering::SeqCst);
}

/// 无来源提前报错也要复位单任务闸门，不能第一次失败后永久卡“进行中”。
#[tokio::test]
async fn start_without_sources_releases_running_flag() {
    let _g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    RUNNING.store(false, Ordering::SeqCst);
    let saved = crate::settings::worker_mirrors();
    crate::settings::save_worker_mirrors(Vec::new());
    let log: crate::util::LogFn = std::sync::Arc::new(|_| {});
    let url = "https://no-source.invalid/file.bin";
    let e1 = start(url.into(), false, log.clone())
        .err()
        .expect("没有来源应报错");
    assert!(e1.contains("没有启用的镜像"), "实际: {e1}");
    let e2 = start(url.into(), false, log)
        .err()
        .expect("第二次仍应报无来源");
    assert!(e2.contains("没有启用的镜像"), "不得卡在已有任务: {e2}");
    crate::settings::save_worker_mirrors(saved);
    RUNNING.store(false, Ordering::SeqCst);
}

/// 切分边界：空区间/0 片不出段；片数多于字节数时每片 1B 且不丢字节；总数守恒且首尾相接。
#[test]
fn cut_even_spans_edge_cases() {
    assert!(cut_even_spans(10, 10, 4).is_empty());
    assert!(cut_even_spans(15, 10, 4).is_empty(), "起止倒挂按空区间");
    assert!(cut_even_spans(0, 100, 0).is_empty());

    for (start, end, x) in [(0u64, 5u64, 100u64), (7, 13, 6), (100, 165, 32), (3, 4, 1)] {
        let spans = cut_even_spans(start, end, x);
        let total: u64 = spans.iter().map(|s| s.end - s.start).sum();
        assert_eq!(total, end - start, "{start}..{end}/{x} 字节必须守恒");
        assert_eq!(spans.first().map(|s| s.start), Some(start));
        assert_eq!(spans.last().map(|s| s.end), Some(end));
        assert!(spans.windows(2).all(|w| w[0].end == w[1].start && w[0].end > w[0].start));
        assert_eq!(spans.len() as u64, x.min(end - start));
        let (min, max) = spans.iter().fold((u64::MAX, 0u64), |(lo, hi), s| {
            let l = s.end - s.start;
            (lo.min(l), hi.max(l))
        });
        assert!(max - min <= 1, "{start}..{end}/{x} 各片长度最多差 1");
    }

    let byte_by_byte = cut_even_spans(4, 7, 32);
    assert_eq!(
        byte_by_byte,
        vec![
            Span { start: 4, end: 5 },
            Span { start: 5, end: 6 },
            Span { start: 6, end: 7 },
        ]
    );
}

/// 从缺口扣胜出片：无保留/空保留原样返回；完全覆盖整段消失；横跨两个缺口时只剪掉重叠部分。
#[test]
fn subtract_span_only_removes_overlap() {
    let gaps = vec![Span { start: 10, end: 20 }, Span { start: 30, end: 40 }];
    assert_eq!(subtract_span(gaps.clone(), None), gaps);
    assert_eq!(subtract_span(gaps.clone(), Some(Span { start: 15, end: 15 })), gaps);
    assert_eq!(subtract_span(gaps.clone(), Some(Span { start: 20, end: 10 })), gaps);

    assert_eq!(
        subtract_span(gaps.clone(), Some(Span { start: 10, end: 20 })),
        vec![Span { start: 30, end: 40 }]
    );
    assert_eq!(
        subtract_span(gaps.clone(), Some(Span { start: 12, end: 18 })),
        vec![
            Span { start: 10, end: 12 },
            Span { start: 18, end: 20 },
            Span { start: 30, end: 40 },
        ]
    );
    assert_eq!(
        subtract_span(gaps.clone(), Some(Span { start: 15, end: 35 })),
        vec![Span { start: 10, end: 15 }, Span { start: 35, end: 40 }]
    );
    assert_eq!(
        subtract_span(gaps, Some(Span { start: 0, end: 100 })),
        Vec::<Span>::new()
    );
}

/// 均分缺口要跨缺口连续铺：字节总量不变、落在原缺口内且按区间递增、不重叠；单缺口时等价于直接均分。
#[test]
fn gaps_even_spans_exact_mapping_across_gaps() {
    let gaps = vec![Span { start: 10, end: 12 }, Span { start: 100, end: 103 }];
    assert_eq!(
        gaps_even_spans(gaps.clone(), 2),
        vec![
            Span { start: 10, end: 12 },
            Span { start: 100, end: 101 },
            Span { start: 101, end: 103 },
        ]
    );

    let many = vec![
        Span { start: 10, end: 15 },
        Span { start: 100, end: 101 },
        Span { start: 500, end: 512 },
    ];
    for x in [1u64, 3, 7, 32, 64] {
        let got = gaps_even_spans(many.clone(), x);
        let total_in: u64 = many.iter().map(|s| s.end - s.start).sum();
        let total_out: u64 = got.iter().map(|s| s.end - s.start).sum();
        assert_eq!(total_out, total_in, "x={x} 字节必须守恒");
        assert!(got.windows(2).all(|w| w[0].end <= w[1].start), "x={x} 必须递增且不重叠");
        for p in &got {
            assert!(
                many.iter().any(|g| g.start <= p.start && p.end <= g.end),
                "x={x} 片 {p:?} 越出原缺口",
            );
        }
    }

    // 单段连续缺口时，等价于直接对区间均分，各片长度最多差 1。
    let one = vec![Span { start: 100, end: 165 }];
    for x in [1u64, 3, 32] {
        let got = gaps_even_spans(one.clone(), x);
        assert_eq!(got, cut_even_spans(100, 165, x), "x={x} 单缺口应等价于均分区间");
        let (min, max) = got.iter().fold((u64::MAX, 0u64), |(lo, hi), s| {
            let l = s.end - s.start;
            (lo.min(l), hi.max(l))
        });
        assert!(max - min <= 1, "x={x} 均分长度应最多差 1: {min}..{max}");
    }

    assert!(gaps_even_spans(Vec::new(), 8).is_empty());
}

/// 下载文件名：剥 query、取最后一段、空段回落 download。
#[test]
fn file_name_of_variants() {
    assert_eq!(file_name_of("https://x.example/a/b/report.pdf?sig=1&x=2"), "report.pdf");
    assert_eq!(file_name_of("https://x.example/a/b/"), "download");
    assert_eq!(file_name_of("https://x.example/a/?"), "download");
    assert_eq!(file_name_of("x.example/a/data.json"), "data.json");
    assert_eq!(file_name_of("https://x.example/单文件.zip"), "单文件.zip");
    assert_eq!(file_name_of("no-slash"), "no-slash");
}