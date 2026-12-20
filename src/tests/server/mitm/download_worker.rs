//! 独立来源编排纯逻辑单测：区间均分、待派队列弹出/回队、抢探路、派发通知、来源收口、URL 装配。

use super::*;
use crate::server::mitm::download::channel::{check_range_start, stream_to_file};

#[test]
fn spans_are_split_by_channel_count_not_fixed_size() {
    // 片数 = 通道数，不是固定大小。12 个通道切 12 片。
    let total = 132_861_859u64;
    let channels = 12usize;
    let spans = plan_spans_with_head(total, channels, 0);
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
    let spans = plan_spans_with_head(total, 1, 0);
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0], (0, total));
}

#[test]
fn spans_more_channels_than_bytes_skips_empty_ranges() {
    // 通道比字节还多：只产出有字节的区间，空片直接丢弃。
    let spans = plan_spans_with_head(3, 8, 0);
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
        dying: false,
        t1_ms,
        t2_ms,
        speed: 0.0,
        speed_ready: false,
        recent: std::collections::VecDeque::new(),
        first_data_at: None,
        run_at: None,
        duds: 0,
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
        cur_end: None,
        piece_at: None,
        piece_bytes: 0,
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
                RobotMsg::CutTail { .. } => {} // 假机器人不真切
            }
        }
    });
    (tx, drx)
}

fn test_report(label: &str, chans: Vec<ChanReport>, speed: f64, t1_ms: u64, t2_ms: u64) -> RobotReport {
    RobotReport {
        label: label.to_string(),
        panel_key: label.to_string(),
        dying: false,
        done: 0,
        t1_ms,
        t2_ms,
        speed,
        speed_ready: speed > 0.0,
        duds: 0,
        chans,
    }
}

fn test_chan_report(id: u64, state: ChanState, in_flight: u64, spans: Vec<Span>) -> ChanReport {
    ChanReport { id, state, in_flight, spans, done: 0, want: 0, own_rate: None }
}

#[test]
fn chan_own_rate_needs_a_second_of_history() {
    // 通道自身速率 = 本片字节 ÷ 自本片首字节以来的时间；不足 1s 的历史不采信。
    let now = Instant::now();
    let mut r = test_robot("源", vec![test_chan(1, ChanState::Busy)], 0, 0);
    assert_eq!(r.report().chans[0].own_rate, None, "这片还没出过数据");
    r.chans[0].piece_at = Some(now - Duration::from_millis(300));
    r.chans[0].piece_bytes = 3_000_000;
    assert_eq!(r.report().chans[0].own_rate, None, "才 0.3s：再快也不采信（可能只是开头一个突发）");
    r.chans[0].piece_at = Some(now - Duration::from_secs(2));
    let rate = r.report().chans[0].own_rate.unwrap();
    assert!((rate - 1500.0).abs() < 1.0, "3MB ÷ 2s = 1500 B/ms: {rate}");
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
fn retire_source_marks_dying_and_clears_the_roster() {
    // 来源下架只做两件事：标死、从"谁负责哪"的名单里划掉全部通道。不交片——
    // 没人负责的区间由主流程对账（覆盖表 vs 名单）补上。
    let mut r = test_robot(
        "源",
        vec![
            ChanStat { id: 1, state: ChanState::Busy, in_flight: 5, spans: vec![(0, 10), (10, 20)], done: 0, want: 30, last_meter: None, cur_end: None, piece_at: None, piece_bytes: 0 },
            ChanStat { id: 2, state: ChanState::Dial, in_flight: 50, spans: vec![(20, 30)], done: 0, want: 10, last_meter: None, cur_end: None, piece_at: None, piece_bytes: 0 },
        ],
        0,
        0,
    );
    retire_source(&mut r);
    assert!(r.dying, "标死");
    assert!(r.chans.is_empty(), "名单清空：所有通道手上的区间从此算没人负责");
    assert!(r.report().dying, "回执带 dying，派发器据此跳过它");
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
fn unowned_keeps_only_ranges_nobody_owns() {
    // 缺口 [0,100)、[200,300)；队列里有 [10,20)，通道手上 [60,70)、[250,400)。
    let lost = unowned(
        vec![(0, 100), (200, 300)],
        vec![(250, 400), (60, 70), (10, 20)],
    );
    assert_eq!(lost, vec![(0, 10), (20, 60), (70, 100), (200, 250)]);
    // 全都有人管 → 没有缺口可清。
    assert!(unowned(vec![(0, 100)], vec![(0, 100)]).is_empty());
}

#[test]
fn split_span_caps_piece_size_and_conserves_bytes() {
    // 对账补缺口时的大段切片：每片不超过上限、首尾相接、总和守恒。
    let max = 2 * 1024 * 1024u64;
    let pieces = split_span((100, 100 + 9 * 1024 * 1024), max);
    assert_eq!(pieces.first().unwrap().0, 100);
    assert_eq!(pieces.last().unwrap().1, 100 + 9 * 1024 * 1024, "末片吃到段尾");
    for w in pieces.windows(2) {
        assert_eq!(w[1].0, w[0].1, "片之间不能缺口/重叠");
    }
    for (s, e) in &pieces {
        assert!(e - s <= max, "每片不超过上限: {}", e - s);
    }
    // 小段不碎：原样一片。
    assert_eq!(split_span((5, 1535), max), vec![(5, 1535)]);
    // 空段不出片。
    assert!(split_span((7, 7), max).is_empty());
}

#[test]
fn range_start_must_match_request_start() {
    // 镜像把区间算错：206 但起点不是要的那个，必须当场判错，不能让字节写进错误位置。
    let ok = |cr: &str| {
        hyper::Response::builder()
            .status(206)
            .header("content-range", cr)
            .body(upstream::BoxBody::new(
                http_body_util::Empty::<bytes::Bytes>::new().map_err(std::io::Error::other),
            ))
            .unwrap()
    };
    assert!(check_range_start(&ok("bytes 500-999/112495959"), 500).is_ok());
    assert!(check_range_start(&ok("BYTES 500-999/*"), 500).is_ok(), "单位不分大小写，总长可以是 *");
    assert!(check_range_start(&ok("bytes 0-499/112495959"), 500).is_err(), "起点不对必须拦");
    let none = hyper::Response::builder().status(206).body(upstream::BoxBody::new(
        http_body_util::Empty::<bytes::Bytes>::new().map_err(std::io::Error::other),
    )).unwrap();
    assert!(check_range_start(&none, 500).is_err(), "缺 Content-Range 必须拦");
}

#[test]
fn live_speed_is_window_bytes_over_elapsed_span() {
    let mut r = test_robot("源", vec![], 0, 0);
    let now = Instant::now();
    // 一个字节都没到：没速度。
    assert_eq!(r.live_speed(now), 0.0, "没首字节就没速度");
    // 首字节 100ms 前才到：跨度不足 250ms 不可信，记 0。
    r.first_data_at = Some(now - Duration::from_millis(100));
    assert_eq!(r.live_speed(now), 0.0, "跨度太短不可信");
    // 首字节 1s 前到，窗口内共 3MB：窗口没填满按实际时长算，3MB ÷ 1s = 3000 B/ms。
    r.first_data_at = Some(now - Duration::from_secs(1));
    r.recent = [(900, 1_000_000u64), (500, 2_000_000)]
        .into_iter()
        .map(|(ms_ago, n)| (now - Duration::from_millis(ms_ago), n))
        .collect();
    assert!((r.live_speed(now) - 3000.0).abs() < 1.0, "按实际时长算: {}", r.live_speed(now));
    // 首字节 10s 前到：只看最近 2s 窗口——3s 前那 5MB 不算，窗口内 3MB ÷ 2s = 1500 B/ms。
    r.first_data_at = Some(now - Duration::from_secs(10));
    r.recent
        .push_front((now - Duration::from_millis(3000), 5_000_000));
    assert!((r.live_speed(now) - 1500.0).abs() < 1.0, "只看窗口内: {}", r.live_speed(now));
}

#[test]
fn robot_report_speed_is_live_while_busy_and_keeps_last_value_when_idle() {
    // 速度是来源级的，通道快照不带速度：所有通道共用那一个值。
    let mut r = test_robot("源", vec![test_chan(1, ChanState::Idle), test_chan(2, ChanState::Idle)], 0, 0);
    assert_eq!(r.report().speed, 0.0, "没测到过速度就是 0");
    r.speed = 2.5;
    r.speed_ready = true;
    let rep = r.report();
    assert_eq!(rep.speed, 2.5, "全空闲：报上次测得值（空闲不等于慢）");
    assert!(rep.speed_ready, "起跑 ok 对外可见");
    assert_eq!(rep.chans.len(), 2);
    // 有通道在忙：按最近到货现算，盖过存着的旧值（旧值是冻结的，会过时）。
    r.chans[0].state = ChanState::Busy;
    let now = Instant::now();
    r.first_data_at = Some(now - Duration::from_secs(1));
    r.recent
        .push_back((now - Duration::from_millis(100), 3_000_000));
    let live = r.report().speed;
    assert!((live - 3000.0).abs() < 1.0, "忙碌时现算: {live}");
}

/// 流式测试的私有临时目录：落盘状态是进程级的，所以串行并指定自己的目录。
fn stream_cache(tag: &str) -> (std::sync::MutexGuard<'static, ()>, std::path::PathBuf) {
    let g = crate::pool::TEST_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("gitport-stream-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    cache::begin_in(dir.join("tmp"));
    (g, dir)
}

#[tokio::test]
async fn stream_writes_unknown_total_and_renames() {
    use bytes::Bytes;
    use http_body_util::BodyExt;

    let (_g, dir) = stream_cache("ok");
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
    assert!(!cache::part_path().exists(), "临时文件放到目标位置后不应残留");
    cache::seal();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stream_length_mismatch_fails_without_leaving_file() {
    use bytes::Bytes;
    use http_body_util::BodyExt;

    let (_g, dir) = stream_cache("bad");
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
    assert!(!cache::part_path().exists(), "失败应删掉临时文件");
    cache::seal();
    let _ = std::fs::remove_dir_all(&dir);
}
