//! 独立来源编排纯逻辑单测：区间均分、待派队列弹出/回队、抢探路、派发通知、来源收口、URL 装配。

use super::*;

#[test]
fn spans_are_split_by_channel_count_not_fixed_size() {
    // 片数 = 通道数，不是固定大小。12 个通道切 12 片。
    let total = 132_861_859u64;
    let channels = 12usize;
    let spans = plan_spans(total, channels);
    assert_eq!(spans.len(), channels, "片数必须等于通道数");
    assert_eq!(spans.first().unwrap().0, 0);
    assert_eq!(spans.last().unwrap().1, total, "末片恰吃到 total");
    for w in spans.windows(2) {
        assert_eq!(w[1].0, w[0].1, "片之间不能缺口/重叠");
    }
    let covered: u64 = spans.iter().map(|(s, e)| e - s).sum();
    assert_eq!(covered, total);
    // 每片大小 = ceil(total/channels)，不出现 8MB 这种固定片。
    let chunk = total.div_ceil(channels as u64);
    assert_eq!(spans[0].1 - spans[0].0, chunk);
}

#[test]
fn spans_one_channel_one_span() {
    // 单通道：一片吃下全部。
    let total = 500_000u64;
    let spans = plan_spans(total, 1);
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0], (0, total));
}

#[test]
fn spans_more_channels_than_bytes_skips_empty_ranges() {
    // 通道比字节还多：只产出有字节的区间，空片直接丢弃。
    let spans = plan_spans(3, 8);
    assert_eq!(spans.len(), 3);
    assert_eq!(spans, vec![(0, 1), (1, 2), (2, 3)]);
    let covered: u64 = spans.iter().map(|(s, e)| e - s).sum();
    assert_eq!(covered, 3);
}

#[test]
fn plan_with_head_covers_prefix_without_overlap() {
    // 探路首包已写 part(0)：首片必须从 0 起盖住这段，其余区间首尾相接吃到总长。
    let total = 100u64;
    let spans = plan_spans_with_head(total, 4, 30);
    assert_eq!(spans[0].0, 0);
    assert!(spans[0].1 >= 30, "首片必须盖住探路首包");
    assert_eq!(spans.last().unwrap().1, total);
    for w in spans.windows(2) {
        assert_eq!(w[1].0, w[0].1, "区间不能缺口/重叠");
    }
    let covered: u64 = spans.iter().map(|(s, e)| e - s).sum();
    assert_eq!(covered, total);
    // 首包已经吃完整文件：只剩一个零下载区间（通道打开发现已有长度直接完成）。
    assert_eq!(plan_spans_with_head(total, 4, total), vec![(0, total)]);
}

#[test]
fn pending_pop_removes_span_and_requeue_restores_it() {
    let mut t = TaskTable::new();
    t.pending.push_back((0, 10));
    t.pending.push_back((10, 20));
    let got = t.pending.pop_front();
    assert_eq!(got, Some((0, 10)), "弹出即从队列消失");
    assert_eq!(t.pending.len(), 1);
    t.pending.push_back(got.unwrap());
    assert_eq!(t.pending.len(), 2, "回队原样推回");
}

#[test]
fn probe_claim_is_mutually_exclusive() {
    let mut table = TaskTable::new();
    let claim = |t: &mut TaskTable| {
        if !t.probe_claimed { t.probe_claimed = true; true } else { false }
    };
    assert!(claim(&mut table));
    assert!(!claim(&mut table), "探大小互斥独占");
    table.probe_claimed = false;
    assert!(claim(&mut table), "让位后可重领");
}

#[test]
fn source_url_mirror_and_direct() {
    let orig = "https://github.com/cli/cli/releases/download/v2.0.0/gh.zip";
    let mirror = SourceKind::Mirror {
        prefix: "https://gh-proxy.com".to_string(),
        template: String::new(),
        orig_url: orig.to_string(),
    };
    assert_eq!(mirror.initial_url(), format!("https://gh-proxy.com/{orig}"));
    let direct = SourceKind::Direct { url: orig.to_string() };
    assert_eq!(direct.initial_url(), orig, "直连用原始 release 链接");
}

fn test_robot(label: &str, chans: Vec<ChanStat>, t1_ms: u64, t2_ms: u64) -> RobotState {
    RobotState {
        label: label.to_string(),
        panel_key: label.to_string(),
        base_url: "https://example.com/file.zip".to_string(),
        done: 0,
        alive: true,
        dying: false,
        t1_ms,
        t2_ms,
        speed: 0.0,
        speed_ready: false,
        run_at: None,
        chans,
    }
}

fn test_chan(id: u64, state: ChanState) -> ChanStat {
    ChanStat {
        id,
        state,
        in_flight: 0,
        spans: Vec::new(),
        done: 0,
        want: 0,
        last_meter: None,
    }
}

fn stream_test_table() -> Arc<Mutex<TaskTable>> {
    let t = TaskTable::new();
    Arc::new(Mutex::new(t))
}

/// 起一个假机器人：按传入的 report 应答 Probe，把收到的 Dispatch 丢进 out。
fn spawn_fake_robot(
    report: RobotReport,
) -> (
    tokio::sync::mpsc::UnboundedSender<RobotMsg>,
    tokio::sync::mpsc::UnboundedReceiver<DispatchMsg>,
) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RobotMsg>();
    let (dtx, drx) = tokio::sync::mpsc::unbounded_channel::<DispatchMsg>();
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            match msg {
                RobotMsg::Probe(reply) => {
                    let _ = reply.send(report.clone());
                }
                RobotMsg::Dispatch(d) => {
                    let _ = dtx.send(d);
                }
                RobotMsg::CutTail { ack, .. } => {
                    let _ = ack.send(());
                }
            }
        }
    });
    (tx, drx)
}

fn test_report(label: &str, chans: Vec<ChanReport>, speed: f64, t1_ms: u64, t2_ms: u64) -> RobotReport {
    RobotReport {
        label: label.to_string(),
        panel_key: label.to_string(),
        alive: true,
        dying: false,
        done: 0,
        t1_ms,
        t2_ms,
        speed,
        speed_ready: speed > 0.0,
        chans,
    }
}

fn test_chan_report(id: u64, state: ChanState, in_flight: u64, spans: Vec<Span>) -> ChanReport {
    ChanReport { id, state, in_flight, spans, done: 0, want: 0 }
}

#[test]
fn chan_mut_locates_by_id_not_first() {
    let mut r = test_robot("源", vec![test_chan(5, ChanState::Idle), test_chan(6, ChanState::Idle)], 0, 0);
    chan_mut(&mut r, 6).unwrap().state = ChanState::Busy;
    assert!(r.chans[0].state == ChanState::Idle);
    assert!(r.chans[1].state == ChanState::Busy);
}

#[tokio::test]
async fn dispatch_new_channel_sends_message_only() {
    let log: crate::util::LogFn = Arc::new(|_| {});
    let mut t = TaskTable::new();
    t.dispatch_era = true;
    // 一条忙碌通道(速度1,in_flight大) → 新建候选 ECT 最小？这里只有一条来源，
    // 忙碌通道 spans.len()==1 会参选，ECT=(1000+100000)/1；新建=1000/1+150。新建赢。
    let report = test_report(
        "源",
        vec![test_chan_report(1, ChanState::Busy, 100_000, vec![(0, 1000)])],
        1.0,
        100,
        50,
    );
    let (handle, mut rx) = spawn_fake_robot(report);
    t.pending.push_back((0, 1000));
    let table = Arc::new(Mutex::new(t));
    dispatch_free(&table, &[handle], &log).await;
    tokio::task::yield_now().await;
    let msg = rx.try_recv().expect("应给机器人发一条指令");
    assert_eq!(msg.span, (0, 1000));
    assert!(matches!(msg.target, DispatchTarget::NewChannel));
    assert!(table.lock().unwrap().pending.is_empty(), "弹出即从待派队列消失");
}

#[tokio::test]
async fn dispatch_idle_channel_sends_channel_id_only() {
    let log: crate::util::LogFn = Arc::new(|_| {});
    let mut t = TaskTable::new();
    t.dispatch_era = true;
    let report = test_report(
        "源",
        vec![test_chan_report(7, ChanState::Idle, 0, vec![])],
        1.0,
        0,
        0,
    );
    let (handle, mut rx) = spawn_fake_robot(report);
    t.pending.push_back((0, 1000));
    let table = Arc::new(Mutex::new(t));
    dispatch_free(&table, &[handle], &log).await;
    tokio::task::yield_now().await;
    let msg = rx.try_recv().expect("应给机器人发一条指令");
    assert_eq!(msg.span, (0, 1000));
    match msg.target {
        DispatchTarget::Channel(id) => assert_eq!(id, 7),
        _ => panic!("空闲通道应发 Channel 指令"),
    }
    assert!(table.lock().unwrap().pending.is_empty());
}

#[tokio::test]
async fn dispatch_keeps_pending_when_no_candidate() {
    let log: crate::util::LogFn = Arc::new(|_| {});
    let mut t = TaskTable::new();
    t.dispatch_era = true;
    // 全部忙碌且队列满(spans.len()==2)，无空闲、达到 MAX_K → 无候选。
    let chans: Vec<ChanReport> = (1..=MAX_K as u64)
        .map(|id| test_chan_report(id, ChanState::Busy, 0, vec![(0, 1), (1, 2)]))
        .collect();
    let (handle, mut rx) = spawn_fake_robot(test_report("源", chans, 1.0, 0, 0));
    t.pending.push_back((0, 1000));
    let table = Arc::new(Mutex::new(t));
    dispatch_free(&table, &[handle], &log).await;
    assert!(rx.try_recv().is_err(), "达到 MAX_K 且无空闲通道时不得派发");
    assert_eq!(table.lock().unwrap().pending.front(), Some(&(0, 1000)), "无候选时区间留在队列");
}

#[test]
fn retire_source_restores_all_spans_and_marks_dying() {
    let mut r = test_robot(
        "源",
        vec![
            ChanStat { id: 1, state: ChanState::Busy, in_flight: 5, spans: vec![(0, 10), (10, 20)], done: 0, want: 30, last_meter: None },
            ChanStat { id: 2, state: ChanState::Dial, in_flight: 50, spans: vec![(20, 30)], done: 0, want: 10, last_meter: None },
        ],
        0,
        0,
    );
    let spans = retire_source(&mut r);
    assert_eq!(spans.len(), 3, "所有通道手上的区间都要取出");
    assert!(r.dying, "标死");
    assert!(r.chans.is_empty(), "通道清空");
    for x in [(0, 10), (10, 20), (20, 30)] {
        assert!(spans.contains(&x), "回队应带原起止: {x:?}");
    }
    assert!(retire_source(&mut r).is_empty(), "再次收口不会凭空多出区间");
}

#[test]
fn cut_to_0_9s_only_when_ect_over_1_5s() {
    // 切量：ECT>1.5s 才切，留=0.9×速度，切=在途−留；ECT≤1.5s 不切。
    let keep_ms = 900.0f64;
    let cut_over_ms = 1500.0f64;
    let speed = 1000.0f64; // B/ms = 1MB/s
    // 在途 100MB：ECT=100000ms > 1.5s → 切
    let in_flight = 100_000_000f64;
    let ect = in_flight / speed;
    assert!(ect > cut_over_ms);
    let keep = (keep_ms * speed) as u64; // 0.9MB
    let cut = (in_flight as u64).saturating_sub(keep);
    assert_eq!(keep, 900_000);
    assert_eq!(cut, 99_100_000);
    assert!((((in_flight - cut as f64) / speed) - keep_ms).abs() < 1.0, "切后 ECT 降为 0.9s");
    // 在途 1.4MB：ECT=1400ms ≤ 1.5s → 不切
    let small = 1_400_000f64;
    assert!(small / speed <= cut_over_ms, "1.4s 不切");
}

#[test]
fn handoff_routes_spans_to_accelerator_while_alive_then_dispatcher() {
    // 自爆兵：加速器活着时回收片进 accel_held 不派发；自爆后进 pending 交派发器。
    let table = Arc::new(Mutex::new(TaskTable::new()));
    assert!(table.lock().unwrap().accel_alive, "初始加速器活着");

    handoff_spans(&table, vec![(0, 100), (100, 200)]);
    {
        let t = table.lock().unwrap();
        assert_eq!(t.accel_held, vec![(0, 100), (100, 200)], "活着：片交加速器");
        assert!(t.pending.is_empty(), "活着：不直接派发");
    }

    // 自爆：把 held 取出交派发器（模拟 accelerate 尾段），置死。
    {
        let mut t = table.lock().unwrap();
        let held = std::mem::take(&mut t.accel_held);
        t.pending.extend(held);
        t.accel_alive = false;
    }
    assert_eq!(table.lock().unwrap().pending.len(), 2);

    handoff_spans(&table, vec![(200, 300)]);
    {
        let t = table.lock().unwrap();
        assert!(t.accel_held.is_empty(), "自爆后不再收片");
        assert_eq!(t.pending.back(), Some(&(200, 300)), "自爆后直接交派发器");
    }
}

#[test]
fn split_cuts_uniform_and_conserves_bytes() {
    // 公式正常路径：m 个不同大小的段切成 X 片，每片 q 或 q+1，总和守恒。
    // 每段都是 q 的整数倍附近（q=5M），保证 ΣL≤X≤ΣU 可行
    let segs: Vec<Span> = vec![(0, 50_000_000), (100_000_000, 130_000_000), (200_000_000, 220_000_000)];
    let total: u64 = segs.iter().map(|(s, e)| e - s).sum();
    let x = 20usize;
    let pieces = split_cuts_into(&segs, x);
    assert_eq!(pieces.len(), x, "片数应为 X");
    let sum: u64 = pieces.iter().map(|(s, e)| e - s).sum();
    assert_eq!(sum, total, "总和守恒");
    let q = total / x as u64;
    for (s, e) in &pieces {
        let len = e - s;
        assert!(len == q || len == q + 1, "每片是 q 或 q+1: {len}");
    }
    // 片必须落在原段内、不跨段
    for (ps, pe) in &pieces {
        assert!(segs.iter().any(|(s, e)| ps >= s && pe <= e), "片不跨原段");
    }
}

#[test]
fn split_cuts_degrades_when_segment_too_small() {
    // 不可行路径：某段小于目标片大小，降级后片数仍=X、总和守恒。
    let segs: Vec<Span> = vec![(0, 5), (100, 103)];
    let total: u64 = segs.iter().map(|(s, e)| e - s).sum();
    let x = 5usize;
    let pieces = split_cuts_into(&segs, x);
    assert_eq!(pieces.len(), x, "降级也切够 X 片");
    let sum: u64 = pieces.iter().map(|(s, e)| e - s).sum();
    assert_eq!(sum, total, "总和守恒");
    for (ps, pe) in &pieces {
        assert!(pe > ps, "每片至少 1 字节");
        assert!(segs.iter().any(|(s, e)| ps >= s && pe <= e), "片不跨原段");
    }
}

#[test]
fn robot_report_carries_source_speed_not_per_chan() {
    // 速度是来源级：report 报机器人存好的 speed，通道快照不带速度。
    let mut r = test_robot("源", vec![test_chan(1, ChanState::Busy), test_chan(2, ChanState::Idle)], 0, 0);
    assert_eq!(r.report().speed, 0.0, "未记速度时来源速度为 0");

    r.speed = 2.5;
    r.speed_ready = true;
    let rep = r.report();
    assert_eq!(rep.speed, 2.5, "上报来源级速度");
    assert!(rep.speed_ready, "起跑 ok 对外可见");
    // 通道快照里没有速度字段——所有通道共用来源级那一个值。
    assert_eq!(rep.chans.len(), 2);
}

#[tokio::test]
async fn stream_writes_unknown_total_and_renames() {
    use bytes::Bytes;
    use http_body_util::BodyExt;

    let dir = std::env::temp_dir().join(format!("gitport-stream-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let table = stream_test_table();
    let body = upstream::BoxBody::new(
        http_body_util::Full::new(Bytes::from_static(b"tail")).map_err(std::io::Error::other),
    );
    let log: crate::util::LogFn = Arc::new(|_| {});
    let n = stream_to_file(
        body,
        Bytes::from_static(b"head"),
        0,
        Some("a.bin"),
        "https://example.com/fallback.zip",
        &dir.to_string_lossy(),
        &table,
        &log,
    )
    .await
    .expect("总长未知也应流式写完");
    assert_eq!(n, 8);
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), b"headtail");
    assert!(
        !dir.join(".a.bin.gitport-part").exists(),
        "临时文件改名后不应残留"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stream_length_mismatch_fails_without_leaving_file() {
    use bytes::Bytes;
    use http_body_util::BodyExt;

    let dir = std::env::temp_dir().join(format!("gitport-stream-bad-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let table = stream_test_table();
    let body = upstream::BoxBody::new(
        http_body_util::Full::new(Bytes::from_static(b"tail")).map_err(std::io::Error::other),
    );
    let log: crate::util::LogFn = Arc::new(|_| {});
    let err = stream_to_file(
        body,
        Bytes::from_static(b"head"),
        999,
        Some("b.bin"),
        "https://example.com/fallback.zip",
        &dir.to_string_lossy(),
        &table,
        &log,
    )
    .await
    .expect_err("实收与总长不符应失败");
    assert!(err.contains("流式长度不符"), "错误应说明长度不符: {err}");
    assert!(!dir.join("b.bin").exists(), "失败不应留下目标文件");
    assert!(
        !dir.join(".b.bin.gitport-part").exists(),
        "失败应删掉临时文件"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
