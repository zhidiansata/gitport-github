//! 多来源分段编排：每个来源一个协调线程，拨号探路后把连接交给第 0 条常驻通道子任务；
//! 协调线程只经营本来源通道：收派发器指令（新建通道 / 转发给已有通道）、收通道子任务退出、
//! 失败时统一收回区间回队。派发器只算 ECT、从待派区间队列弹一个区间、往来源指令通道发通知。
//! 通道子任务只有「一条常驻 h1 连接 + 一个任务接收口」，片完待机复用；共享任务表传递 total 与速度档案。

use super::*;
use crate::server::upstream::{self};
use http_body_util::BodyExt;
use std::io::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
mod channel;
use channel::{channel_task, dial_h1, ChanExit, ChanState, ChanStat};

/// 派发器/加速器问机器人的回执超时（与主循环一拍对齐）。
const ASK_TIMEOUT_MS: u64 = 200;
/// 主循环无进展判失败的轮数（200ms × 300 = 60s）。
const NO_PROGRESS_ROUNDS: u32 = 300;
/// 连续坏连接上限：到数就不再给这个来源新开通道（镜像随机给坏连接，免得对拨不通的源无限重拨），
/// 已有的通道照用；哪条新连接一出货立刻清零。
const MAX_DUDS: u32 = 3;
/// 来源速度的计时窗口：最近这么多秒内的到货字节 ÷ 计时跨度。
const SPEED_WINDOW: Duration = Duration::from_secs(2);
/// 速度最短计时跨度：短于它不可信（开头几帧常是连发到达，会算出天文数字），记 0 = 暂无可信速度。
const SPEED_MIN_SPAN: Duration = Duration::from_millis(250);
/// 对账补缺口时的切片上限：没人管的大段切成不超过这么大的片再派，收尾时才有多条通道并行接手。
const SWEEP_PIECE: u64 = 2 * 1024 * 1024;
/// 加速器下刀的门槛：得有 ≥3 倍速、且不低于 200 B/ms 的空闲通道接尾片。
/// 没有明显更快的接手人就不切——切了又派回慢通道，只会原地打转。
const CUT_FASTER: f64 = 3.0;
const CUT_FLOOR: f64 = 200.0;
/// 两轮切尾之间的最小间隔：主循环转得很快，不设间隔会对同一批通道追着切。
const CUT_COOLDOWN: Duration = Duration::from_millis(500);
/// 通道自身速率的最短采信时长：刚开始那一下的速率不算数（可能只是开头一个突发）。
const OWN_RATE_MIN_SPAN: Duration = Duration::from_secs(1);
/// 按通道自身速率算，剩余要超过这么久才切它（比来源级的 1.5s 门槛宽，免得误伤正常连接）。
const OWN_CUT_MS: f64 = 3000.0;
/// 兜底清扫的间隔：队列空着时每隔这么久对一次账（覆盖表 vs 队列 + 各通道手上的片）。
const SWEEP_EVERY: Duration = Duration::from_secs(1);

/// 字节区间 (起点, 终点)；带着完整起止一路走，回队原样推回。
type Span = (u64, u64);

/// 派发器 → 来源机器人的指令。
struct DispatchMsg {
    span: Span,
    target: DispatchTarget,
}

enum DispatchTarget {
    NewChannel,
    Channel(u64),
}

/// 派发器/加速器 → 机器人的消息：派片指令 / 询问第一手状态。
enum RobotMsg {
    Dispatch(DispatchMsg),
    /// 回执口：机器人现查自己的状态塞回去。
    Probe(tokio::sync::oneshot::Sender<RobotReport>),
    /// 加速器切尾：把本机器人某通道当前片的终点缩到 new_end。只管这一件事——
    /// 通道写到新终点就收工退场，尾段从此没人负责，由主流程对账后重新派。不回执、不算尾巴。
    CutTail {
        chan_id: u64,
        start: u64,
        new_end: u64,
    },
}

/// 单条通道的回执快照：报通道自身状态，来源级速度归机器人；own_rate 是这条通道自己的实际速率。
#[derive(Clone)]
struct ChanReport {
    id: u64,
    state: ChanState,
    in_flight: u64,
    spans: Vec<Span>,
    /// 本通道累计下过 / 这轮分配到的字节（面板明细）。
    done: u64,
    want: u64,
    /// 这条通道在当前片上的实际速率 B/ms（本片字节 ÷ 自本片首字节以来的时间）；
    /// 不足 OWN_RATE_MIN_SPAN 的历史不予采信，记 None。
    own_rate: Option<f64>,
}

/// 机器人回执：被问时现查现回，不读任何共享表里的来源状态。
#[derive(Clone)]
struct RobotReport {
    label: String,
    /// 面板稳定键（label0，直连不带 IP）——初始上板与后续更新用同一个键。
    panel_key: String,
    dying: bool,
    done: u64,
    t1_ms: u64,
    t2_ms: u64,
    /// 来源级速度 B/ms：最近到货现算（见 RobotState::live_speed），空闲时为上次测得值。
    speed: f64,
    /// 起跑 3s 到点对外说 ok——加速器据此判定该源已就绪。
    speed_ready: bool,
    /// 连续坏连接数（见 MAX_DUDS）：派发器据此决定还给不给本来源开新通道。
    duds: u32,
    chans: Vec<ChanReport>,
}

/// 机器人自己攥着的状态——表里一份不留，被问才给快照。
struct RobotState {
    label: String,
    /// 面板稳定键（label0，直连不带 IP）。
    panel_key: String,
    base_url: String,
    done: u64,
    dying: bool,
    t1_ms: u64,
    t2_ms: u64,
    /// 来源级速度 B/ms：最近一个计时窗口内的到货字节 ÷ 跨度，每拍现算；
    /// 全空闲时保留上次数值（空闲不等于慢），派发器/加速器按它算 ECT。
    speed: f64,
    /// 起跑 3s 到点对外说 ok——加速器据此判定该源已就绪。
    speed_ready: bool,
    /// 最近到货时间轴 (时刻, 字节)：本来源所有通道每写一帧记一笔，只留计时窗口内的。
    recent: std::collections::VecDeque<(Instant, u64)>,
    /// 本来源首个数据字节到达时刻：速度计时起点（不含建连/等首字节）。
    first_data_at: Option<Instant>,
    /// 起跑基准时刻（第一条通道开跑），用于计时 3s。
    run_at: Option<Instant>,
    /// 连续坏连接数（见 MAX_DUDS）：新拨失败/没出过货就断 +1，新连接首次出货清零。
    duds: u32,
    chans: Vec<ChanStat>,
}

impl RobotState {
    /// 到货记账：本来源任一通道写下一帧就记一笔（帧循环持 robot 锁调用）。
    fn note_data(&mut self, n: u64) {
        let now = Instant::now();
        if self.first_data_at.is_none() {
            self.first_data_at = Some(now);
        }
        self.recent.push_back((now, n));
        self.done += n;
        // 时间轴只留计时窗口附近的（多留 1s 余量，免得每帧都弹头）。
        let keep = SPEED_WINDOW + Duration::from_secs(1);
        while self
            .recent
            .front()
            .is_some_and(|(t, _)| now.duration_since(*t) > keep)
        {
            self.recent.pop_front();
        }
    }

    /// 来源级现速 (B/ms)：最近一个计时窗口内的到货字节 ÷ 计时跨度（总字节÷时间跨度口径）。
    /// 跨度 = min(窗口, 自首字节起的时间)：刚起步的来源按实际时长算，不因窗口没填满被低估；
    /// 跨度不足 SPEED_MIN_SPAN 记 0（开头几帧连发，算出来不是吞吐）。
    fn live_speed(&self, now: Instant) -> f64 {
        let Some(first) = self.first_data_at else {
            return 0.0;
        };
        let span = now.saturating_duration_since(first).min(SPEED_WINDOW);
        if span < SPEED_MIN_SPAN {
            return 0.0;
        }
        let since = now - SPEED_WINDOW;
        let bytes: u64 = self
            .recent
            .iter()
            .rev()
            .take_while(|(t, _)| *t >= since)
            .map(|(_, n)| *n)
            .sum();
        bytes as f64 / (span.as_secs_f64() * 1000.0)
    }

    /// 被问时现查快照：来源速度是来源级的；每条通道另报自己的实际速率（见 ChanReport::own_rate）。
    fn report(&self) -> RobotReport {
        // 有通道在忙：速度现算现报；全空闲：报上次测得值（空闲不等于慢）。
        let now = Instant::now();
        let busy = self.chans.iter().any(|c| c.state == ChanState::Busy);
        RobotReport {
            label: self.label.clone(),
            panel_key: self.panel_key.clone(),
            dying: self.dying,
            done: self.done,
            t1_ms: self.t1_ms,
            t2_ms: self.t2_ms,
            speed: if busy {
                self.live_speed(now)
            } else {
                self.speed
            },
            speed_ready: self.speed_ready,
            duds: self.duds,
            chans: self
                .chans
                .iter()
                .map(|c| ChanReport {
                    id: c.id,
                    state: c.state,
                    in_flight: c.in_flight,
                    spans: c.spans.clone(),
                    done: c.done,
                    want: c.want,
                    own_rate: c.piece_at.and_then(|at| {
                        let span = now.saturating_duration_since(at);
                        (span >= OWN_RATE_MIN_SPAN)
                            .then(|| c.piece_bytes as f64 / (span.as_secs_f64() * 1000.0))
                    }),
                })
                .collect(),
        }
    }
}

static CHAN_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct TaskTable {
    /// 首字节胜出标志：胜者的探路通道收到第一个数据帧时置位 + 敲钟。
    first_win: bool,
    /// 胜出通道 id（置位者自己登记）：其余探路通道见 first_win 且非己即自毁。
    /// 胜者一产生主循环就切片（不等探路片收满）：探路片只是一片普通区间，赢家中途死了由对账补。
    probe_won: Option<u64>,
    /// 探大小定案的总长（None = 没定案）。
    total: Option<u64>,
    /// 服务器给的文件名。
    name: Option<String>,
    /// 探路片落盘字节数（切初始区间时首片要盖住这段）。
    head_len: u64,
    /// 待派区间队列：调出即从队列消失。
    pending: std::collections::VecDeque<Span>,
    /// 派发器已从队列取出、还没交到机器人手上的片（问机器人回执的那几毫秒）：
    /// 对账时算"有人负责"，免得被当成没人管的缺口重复派。
    in_transit: Vec<Span>,
    /// 退场计数：有通道退场/被切就 +1。主流程见到它变了立刻对账（可能有区间没人管了）。
    orphan_seq: u64,
    /// 分片是否已就绪（建连全部结束 + total 定案后切一次）；未就绪期即探路阶段，通道据此认探路片。
    spans_ready: bool,
    /// 还在跑的来源任务数。
    alive_workers: usize,
    /// 取消/收尾信号。
    cancel: bool,
    /// 加速器上一轮下刀的时刻（冷却用）。
    last_cut_at: Option<Instant>,
    /// 警报钟：来源下架、片回队时敲响，主流程派发器醒来派片。
    /// Arc 化：锁内克隆出句柄再挂起等待，避免 std 锁守卫跨 await（!Send）。
    /// 只用 notify_one（存许可）：敲钟时主流程正忙也不丢这一声，不用干等下一拍 200ms。
    bell: Arc<tokio::sync::Notify>,
    /// 流式模式：探路发现 200 不支持 Range，单源写到底；其他来源线程据此自毁。
    streaming: bool,
    /// 流式线程是否已收工（成功或失败）。
    stream_done: bool,
    /// 流式失败原因。
    stream_error: Option<String>,
    /// 流式成功落盘字节。
    stream_written: u64,
}

impl TaskTable {
    fn new() -> Self {
        Self {
            first_win: false,
            probe_won: None,
            total: None,
            name: None,
            head_len: 0,
            pending: std::collections::VecDeque::new(),
            in_transit: Vec::new(),
            orphan_seq: 0,
            spans_ready: false,
            alive_workers: 0,
            cancel: false,
            last_cut_at: None,
            bell: Arc::new(tokio::sync::Notify::new()),
            streaming: false,
            stream_done: false,
            stream_error: None,
            stream_written: 0,
        }
    }
}

/// 按通道号定位机器人内通道档案。
fn chan_mut<'a>(s: &'a mut RobotState, chan_id: u64) -> Option<&'a mut ChanStat> {
    s.chans.iter_mut().find(|c| c.id == chan_id)
}

/// 该通道是否仍在机器人通道档案里（来源下架清空通道后即为 false）。
fn chan_alive(s: &RobotState, chan_id: u64) -> bool {
    s.chans.iter().any(|c| c.id == chan_id)
}

/// 206 响应的 Content-Range 起点必须等于请求起点：镜像把区间算错/无视 Range 时，
/// 字节会静静地写进错误位置——文件大小对、内容错，事后无从发现。缺失/畸形一律不算数。
fn check_range_start(resp: &hyper::Response<upstream::BoxBody>, want: u64) -> Result<(), String> {
    let bad = |why: &str| Err(format!("Content-Range 起点不符({why}): 要 {want}"));
    let Some(cr) = resp
        .headers()
        .get(http::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    else {
        return bad("缺失");
    };
    let mut parts = cr.splitn(2, ' ');
    let unit_ok = parts
        .next()
        .is_some_and(|u| u.eq_ignore_ascii_case("bytes"));
    let start = parts
        .next()
        .and_then(|rest| rest.split('-').next())
        .and_then(|a| a.trim().parse::<u64>().ok());
    if unit_ok && start == Some(want) {
        Ok(())
    } else {
        bad(&format!("实得 {cr:?}"))
    }
}

/// 来源下架：标死，并从"谁负责哪"的名单里划掉全部通道。
/// 通道手上的片不用交——落盘是按绝对位置写的，谁下过多少磁盘上都有数；
/// 没人负责的区间由主流程对账（覆盖表 vs 名单）自然看见并重新派。
fn retire_source(s: &mut RobotState) {
    s.dying = true;
    s.chans.clear();
}

/// 有通道退场/被切：名单变了，可能留下没人负责的区间。记一笔并敲钟，主流程立刻对账。
fn note_orphan(table: &Arc<Mutex<TaskTable>>) {
    let mut t = table.lock().unwrap();
    t.orphan_seq += 1;
    t.bell.notify_one();
}

/// 取消/已切流式快照：各处自毁判定共用的单一问句。
fn stopped(table: &Arc<Mutex<TaskTable>>) -> bool {
    let t = table.lock().unwrap();
    t.cancel || t.streaming
}

/// 摘除通道三连：两条名单（来源协调线程的 channels + 机器人档案）划掉 + 敲对账钟。
/// duds 计数与日志归调用方。
fn drop_chan(
    channels: &mut Vec<(u64, tokio::sync::mpsc::UnboundedSender<Span>)>,
    robot: &Arc<Mutex<RobotState>>,
    table: &Arc<Mutex<TaskTable>>,
    chan_id: u64,
) {
    channels.retain(|(id, _)| *id != chan_id);
    robot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .chans
        .retain(|c| c.id != chan_id);
    note_orphan(table);
}

/// 均分切块：把 [start,end) 切成 n 片，每片等大（末片吸收尾差）、首尾相接。
fn cut_spans(start: u64, end: u64, n: u64) -> Vec<Span> {
    let len = end.saturating_sub(start);
    if len == 0 {
        return Vec::new();
    }
    let piece = len.div_ceil(n.max(1));
    let mut out = Vec::new();
    let mut s = start;
    while s < end {
        let e = (s + piece).min(end);
        if e > s {
            out.push((s, e));
        }
        s = e;
    }
    out
}

/// 同均分，但首片必须盖住探路已落盘的 [0, head)：把 [head,total) 分给 n 条通道后把首片起点拨回 0。
fn plan_spans_with_head(total: u64, channels: usize, head: u64) -> Vec<Span> {
    let head = head.min(total);
    if head == total {
        return if total == 0 {
            Vec::new()
        } else {
            vec![(0, total)]
        };
    }
    let mut out = cut_spans(head, total, channels as u64);
    out[0].0 = 0;
    out
}

enum SourceKind {
    Mirror {
        prefix: String,
        template: String,
        orig_url: String,
    },
    Direct {
        url: String,
    },
}

impl SourceKind {
    fn initial_url(&self) -> String {
        match self {
            SourceKind::Mirror {
                prefix,
                template,
                orig_url,
            } => mirror_url(prefix, template, orig_url),
            SourceKind::Direct { url } => url.clone(),
        }
    }
}

/// 收集来源：镜像读 settings.json（on && !invalid），直连从原 URL 拨；带 token 的链接只走直连。
fn collect_sources(url: &str) -> Vec<(String, SourceKind)> {
    let mut out: Vec<(String, SourceKind)> = if probe::has_token(url) {
        Vec::new()
    } else {
        crate::settings::worker_mirrors()
            .into_iter()
            .filter(|w| w.on && !w.invalid)
            .map(|w| {
                (
                    host_of(&w.url),
                    SourceKind::Mirror {
                        prefix: w.url.clone(),
                        template: w.template.clone(),
                        orig_url: url.to_string(),
                    },
                )
            })
            .collect()
    };
    out.push(("直连".to_string(), SourceKind::Direct { url: url.to_string() }));
    out
}

/// 来源协调线程：拨号建连后把连接交给第 0 条通道子任务并发探路片，自己只管本来源通道：
/// 收派发器通知（新建通道 / 转发给已有通道）、收通道子任务退出结果、失败时统一收口回队。
async fn source_worker(
    label0: String,
    kind: SourceKind,
    save_dir: String,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<RobotMsg>,
    table: Arc<Mutex<TaskTable>>,
    log: LogFn,
) {
    // 退出即销活 + 面板移除：无论哪条路径 return，都减全局计数、把本来源从面板彻底删掉。
    struct AliveGuard(Arc<Mutex<TaskTable>>, String);
    impl Drop for AliveGuard {
        fn drop(&mut self) {
            let mut t = self.0.lock().unwrap();
            t.alive_workers = t.alive_workers.saturating_sub(1);
            drop(t);
            ui_remove(&self.1);
        }
    }
    let _alive = AliveGuard(table.clone(), label0.clone());

    // 机器人自己攥状态；通道子任务共享这份 Arc。
    let robot = Arc::new(Mutex::new(RobotState {
        label: label0.clone(),
        panel_key: label0.clone(),
        base_url: String::new(),
        done: 0,
        dying: false,
        t1_ms: 0,
        t2_ms: 0,
        speed: 0.0,
        speed_ready: false,
        recent: std::collections::VecDeque::new(),
        first_data_at: None,
        run_at: None,
        duds: 0,
        chans: Vec::new(),
    }));
    // 被问就现查现回——不读任何共享表里的来源状态。
    {
        let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
        r.base_url = kind.initial_url();
    }

    let original_url = kind.initial_url();
    let url = original_url.clone();
    let host = host_of(&url);
    let t1 = Instant::now();
    let (conn, endpoint) = match dial_h1(&host, &log).await {
        Ok((d, ep)) => (d, ep),
        Err(e) => {
            (log)(&format!("[建连] {label0} ❌ {e}"));
            return;
        }
    };
    let t1_ms = t1.elapsed().as_millis() as u64;
    (log)(&format!("[建连] {label0} ✅h1 {endpoint}"));
    let label = if label0 == "直连" {
        format!("直连 {endpoint}")
    } else {
        label0
    };
    // 建连连接升级为可复用 h1 句柄，直接交给第 0 条通道子任务跑探路片。
    let conn = match upstream::h1_connect(conn).await {
        Ok(s) => Some(s),
        Err(e) => {
            (log)(&format!("[建连] {label} ❌ {e}"));
            return;
        }
    };
    let mut my_chan_id;
    let probe_chan_id;
    {
        let t = table.lock().unwrap();
        if t.streaming {
            return; // 别的来源已切流式：本线程自毁
        }
        let chan_id = CHAN_SEQ.fetch_add(1, Ordering::Relaxed);
        {
            let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
            r.label = label.clone();
            r.t1_ms = t1_ms;
            // 探路片记进名单：它是 [0, 512K) 这段区间的负责人（探路片不进 want 账，只占名单）。
            // 主循环在胜者一产生就切片，对账要能看到这段有人负责。
            r.chans.push(ChanStat::new(
                chan_id,
                ChanState::Idle,
                0,
                vec![(0, super::probe::PROBE_LEN)],
                0,
            ));
        }
        my_chan_id = chan_id;
        probe_chan_id = chan_id; // 探路通道号固定：败者等它自毁后才领起步片
    }

    // 本来源机器人持有全部通道子任务与其任务发送口；建连连接直接交给第 0 条通道。
    let mut js: tokio::task::JoinSet<(u64, ChanExit)> = tokio::task::JoinSet::new();
    let (tx0, rx0) = tokio::sync::mpsc::unbounded_channel::<Span>();
    let mut channels: Vec<(u64, tokio::sync::mpsc::UnboundedSender<Span>)> =
        vec![(my_chan_id, tx0.clone())];
    js.spawn(channel_task(
        my_chan_id,
        conn,
        url,
        rx0,
        table.clone(),
        robot.clone(),
        label.clone(),
        log.clone(),
        save_dir.clone(),
    ));

    // 并行探路：探路片 [0, 512K) 直发第 0 通道（不进账），全源同时开跑。
    // 谁先吐首字节谁赢（表 first_win 广播），败者通道自毁、来源线程原地等起步片；
    // 胜者把 512KB 收满落 part(0)，探路收场后主循环按存活来源数切起步片。
    if tx0.send((0, super::probe::PROBE_LEN)).is_err() {
        (log)(&format!("[来源] {label} 探路片发送失败, 来源下架"));
        return;
    }

    let mut first_span_sent = false;

    enum SrcEv {
        Msg(RobotMsg),
        Exit(Result<(u64, ChanExit), tokio::task::JoinError>),
        Tick,
    }
    loop {
            let ev = tokio::select! {
            m = rx.recv() => match m { Some(m) => SrcEv::Msg(m), None => break },
            // 空集时禁用本臂（join_next 对空集立即返回 None，会忙等）。
            r = js.join_next(), if !js.is_empty() => match r { Some(r) => SrcEv::Exit(r), None => SrcEv::Tick },
            _ = tokio::time::sleep(Duration::from_millis(200)) => SrcEv::Tick,
        };
        match ev {
            SrcEv::Msg(RobotMsg::Probe(reply)) => {
                // 被问：现查自己的第一手状态回执，不读共享表。
                let report = robot.lock().unwrap_or_else(|e| e.into_inner()).report();
                let _ = reply.send(report);
            }
            SrcEv::Msg(RobotMsg::CutTail { chan_id, start, new_end }) => {
                // 切尾只做一件事：把这条通道当前片的终点改小。通道写到新终点就收工退场，
                // 尾段从此不在名单上，主流程对账看见就重新派。不回执、不算尾巴。
                // 片已不在这条通道手上（下完了/换片了）就什么都不动——这时改终点改的是它手上另一片。
                let landed = {
                    let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                    chan_mut(&mut s, chan_id).is_some_and(|c| {
                        let Some(span) = c.spans.iter_mut().find(|(a, _)| *a == start) else {
                            return false;
                        };
                        if new_end > start && new_end < span.1 {
                            span.1 = new_end;
                        }
                        if let Some(ce) = &c.cur_end {
                            ce.store(new_end, Ordering::Relaxed);
                        }
                        true
                    })
                };
                if landed {
                    note_orphan(&table);
                }
            }
            SrcEv::Msg(RobotMsg::Dispatch(m)) => {
                match m.target {
                    DispatchTarget::NewChannel => {
                        let base_url = robot
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .base_url
                            .clone();
                        let new_id = CHAN_SEQ.fetch_add(1, Ordering::Relaxed);
                        let accepted = {
                            let cancel_streaming = stopped(&table);
                            let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                            if cancel_streaming
                                || s.dying
                                || s.chans.iter().any(|c| c.state == ChanState::Dial)
                            {
                                false
                            } else {
                                let len = m.span.1.saturating_sub(m.span.0);
                                s.chans.push(ChanStat::new(
                                    new_id,
                                    ChanState::Dial,
                                    len,
                                    vec![m.span],
                                    len,
                                ));
                                true
                            }
                        };
                        if !accepted {
                            table.lock().unwrap().pending.push_back(m.span);
                        } else {
                            let (tx, crx) = tokio::sync::mpsc::unbounded_channel::<Span>();
                            channels.push((new_id, tx.clone()));
                            js.spawn(channel_task(
                                new_id,
                                None,
                                base_url,
                                crx,
                                table.clone(),
                                robot.clone(),
                                label.clone(),
                                log.clone(),
                                save_dir.clone(),
                            ));
                            if tx.send(m.span).is_err() {
                                let spans = {
                                    let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                                    let sp = chan_mut(&mut s, new_id)
                                        .map(|c| std::mem::take(&mut c.spans))
                                        .unwrap_or_default();
                                    s.chans.retain(|c| c.id != new_id);
                                    sp
                                };
                                let mut t = table.lock().unwrap();
                                for r in spans {
                                    t.pending.push_back(r);
                                }
                                channels.retain(|(id, _)| *id != new_id);
                            } else {
                                (log)(&format!("[扩容] 通道#{new_id} {label} 拨号中"));
                            }
                        }
                    }
                    DispatchTarget::Channel(chan_id) => {
                        let sender = channels
                            .iter()
                            .find(|(id, _)| *id == chan_id)
                            .map(|(_, tx)| tx.clone());
                        let mut added = false;
                        let mut done = false;
                        if let Some(sender) = sender {
                            added = {
                                let cancel_streaming = stopped(&table);
                                let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                                if cancel_streaming || s.dying {
                                    false
                                } else if let Some(c) = chan_mut(&mut s, chan_id) {
                                    if c.state == ChanState::Dial || c.spans.len() >= 2 {
                                        false
                                    } else {
                                        c.want += m.span.1.saturating_sub(m.span.0);
                                        c.spans.push(m.span);
                                        if c.state == ChanState::Idle {
                                            c.state = ChanState::Busy;
                                            c.in_flight = m.span.1.saturating_sub(m.span.0);
                                        }
                                        true
                                    }
                                } else {
                                    false
                                }
                            };
                            if added && sender.send(m.span).is_ok() {
                                done = true;
                            }
                        }
                        if !done {
                            if added {
                                let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(c) = chan_mut(&mut s, chan_id) {
                                    c.spans.retain(|r| *r != m.span);
                                }
                            }
                            let mut t = table.lock().unwrap();
                            t.pending.push_back(m.span);
                            t.bell.notify_one();
                        }
                    }
                }
                table.lock().unwrap().bell.notify_one();
            }
            SrcEv::Exit(Ok((chan_id, exit))) => match exit {
                ChanExit::DialFailed(reason) => {
                    // 新拨没成：从名单划掉这条通道、记一笔坏连接。
                    // 它领的片从此没人负责，主流程对账会补上，这里不用交。
                    let n = {
                        let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                        let n = chan_mut(&mut s, chan_id).map_or(0, |c| c.spans.len());
                        s.duds += 1;
                        n
                    };
                    drop_chan(&mut channels, &robot, &table, chan_id);
                    (log)(&format!(
                        "[扩容] 通道#{chan_id} {label} ❌ {reason}, 摘除通道, {n} 片没了主"
                    ));
                }
                ChanExit::DownloadFailed(reason) => {
                    // 同来源还有别的通道出过货 = 只是这一条连接坏了：只摘它，来源留着
                    // （镜像随机给坏连接，整来源下架会把正在飞的好通道一起掐死）。
                    // 一个出货的都没有才整来源下架。两种都不交片：主流程对账自会补上没人负责的区间。
                    let solo = robot
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .chans
                        .iter()
                        .any(|c| c.id != chan_id && c.done > 0);
                    if solo {
                        drop_chan(&mut channels, &robot, &table, chan_id);
                        robot.lock().unwrap_or_else(|e| e.into_inner()).duds += 1;
                        (log)(&format!(
                            "[通道] 通道#{chan_id} {label} ❌ {reason}, 只摘这条连接"
                        ));
                    } else {
                        channels.clear();
                        retire_source(&mut robot.lock().unwrap_or_else(|e| e.into_inner()));
                        note_orphan(&table);
                        (log)(&format!(
                            "[来源] {label} 通道#{chan_id} 片中断: {reason}, 来源下架"
                        ));
                        js.abort_all();
                        return;
                    }
                }
                ChanExit::Stopped => {
                    // 主动退场（探路败者自毁/切尾收工/被替换）：从名单划掉，什么都不用交。
                    drop_chan(&mut channels, &robot, &table, chan_id);
                }
            },
            SrcEv::Exit(Err(e)) => {
                // 通道子任务崩了：整来源下架（名单清空）。没人负责的区间主流程对账补上。
                channels.clear();
                retire_source(&mut robot.lock().unwrap_or_else(|e| e.into_inner()));
                note_orphan(&table);
                (log)(&format!(
                    "[来源] {label} 通道任务异常: {e}, 来源下架"
                ));
                js.abort_all();
                return;
            }
            SrcEv::Tick => {
                let cancel_streaming = stopped(&table);
                // 分片就绪且还没领起步片：从待派队列领一片。取消/已切流式则本线程自毁。
                if !first_span_sent {
                    let ready = {
                        let t = table.lock().unwrap();
                        (t.spans_ready, t.cancel || t.streaming, t.probe_won)
                    };
                    if ready.1 {
                        break; // 取消或已切流式：本线程自毁
                    }
                    let mine_won = ready.2 == Some(probe_chan_id);
                    if ready.0 {
                        // 胜者直接用探路通道接着下（起步片排在探路片后面）。
                        // 败者的探路通道还在等首帧、稍后自毁——不等它，现拨一条下载通道领片；
                        // 起步片不能发进正在探路的通道（它退场时会连带丢掉）。
                        let have_download_chan = channels.iter().any(|(id, _)| *id != probe_chan_id);
                        if !mine_won && !have_download_chan {
                            let base_url = robot
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .base_url
                                .clone();
                            let new_id = CHAN_SEQ.fetch_add(1, Ordering::Relaxed);
                            // 通道档案必须登记：通道子任务拨完号要查自己在册才肯干活，领到的片也记在这份
                            // 名单上（对账据此知道这段有人负责）。漏登记 = 通道自判已死退出，片凭空丢失。
                            robot
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .chans
                                .push(ChanStat::new(new_id, ChanState::Dial, 0, Vec::new(), 0));
                            let (ntx, nrx) = tokio::sync::mpsc::unbounded_channel::<Span>();
                            js.spawn(channel_task(
                                new_id,
                                None,
                                base_url,
                                nrx,
                                table.clone(),
                                robot.clone(),
                                label.clone(),
                                log.clone(),
                                save_dir.clone(),
                            ));
                            channels.push((new_id, ntx.clone()));
                            my_chan_id = new_id;
                        }
                        let initial_span = {
                            let mut t = table.lock().unwrap();
                            let r = t.pending.pop_front();
                            if let Some(span) = r {
                                let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(c) = chan_mut(&mut s, my_chan_id) {
                                    c.want += span.1.saturating_sub(span.0);
                                    c.spans.push(span);
                                }
                            }
                            r
                        };
                        if let Some(span) = initial_span {
                            let tx = &channels
                                .iter()
                                .find(|(id, _)| *id == my_chan_id)
                                .expect("领片通道刚已登记")
                                .1;
                            if tx.send(span).is_err() {
                                // 通道已经没了：从名单划掉，这片没人负责了，主流程对账补上。
                                drop_chan(&mut channels, &robot, &table, my_chan_id);
                            }
                        }
                        first_span_sent = true;
                    }
                }
                let now = Instant::now();
                let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                if cancel_streaming || s.dying {
                    break;
                }
                // 速度是活的：有通道在忙就按最近到货量刷新，留给全空闲时报（空闲不等于慢）。
                let busy = s.chans.iter().any(|c| c.state == ChanState::Busy);
                let live = s.live_speed(now);
                if busy && live > 0.0 {
                    s.speed = live;
                }
                // 起跑 3s 到点：量到可信速度才对外说 ok；量不到（0）不发 ok，下一拍再量——
                // 首帧3s/传输帧2s 的超时路径会把真不出货的来源下架。
                if !s.speed_ready {
                    let due = s
                        .run_at
                        .map(|at| now.duration_since(at) >= Duration::from_secs(3))
                        .unwrap_or(false);
                    if due && live > 0.0 {
                        s.speed_ready = true;
                        drop(s);
                        (log)(&format!("[就绪] {label} 起跑3s ok, 来源速度 {live:.3} B/ms"));
                    }
                }
            }
        }
    }
    js.abort_all();
}

/// run() 存活期间挂着所有来源协调线程，返回即 abort；各来源的通道子任务随 JoinSet 一起中止。
struct WorkerGuard(Vec<tokio::task::JoinHandle<()>>);
impl Drop for WorkerGuard {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

/// 临时文件夹守卫：run() 任何一条路径退出（完成/失败/取消）都封存缓存、删掉整个临时文件夹。
/// 声明在 WorkerGuard 之前，保证来源线程先被掐掉再删。
struct TmpGuard;
impl Drop for TmpGuard {
    fn drop(&mut self) {
        let dir = cache::tmp_dir();
        cache::seal();
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// 对账：覆盖表里没盖住的区间，扣掉待派队列、派发途中、和所有通道手上登记的片，
/// 剩下的就是"没人管"的——切成片塞回待派队列。返回塞回去的片数。
/// 这是唯一的"回队"途径：通道退场/被切/来源下架都不交片，只要名单里没了、盘上又没盖住，这里就补。
fn sweep_gaps(table: &Arc<Mutex<TaskTable>>, reports: &[Option<RobotReport>]) -> usize {
    let gaps = cache::gaps();
    if gaps.is_empty() {
        return 0;
    }
    let mut owned: Vec<Span> = {
        let t = table.lock().unwrap();
        t.pending.iter().chain(t.in_transit.iter()).copied().collect()
    };
    for rep in reports.iter().flatten() {
        for c in &rep.chans {
            owned.extend(c.spans.iter().copied());
        }
    }
    let pieces: Vec<Span> = unowned(gaps, owned)
        .iter()
        .flat_map(|&s| split_span(s, SWEEP_PIECE))
        .collect();
    if pieces.is_empty() {
        return 0;
    }
    let mut t = table.lock().unwrap();
    for s in &pieces {
        t.pending.push_back(*s);
    }
    t.bell.notify_one();
    pieces.len()
}

/// 把一段区间均分成每片不超过 max 的若干片（首尾相接、末片吸收尾差）；不足一片就原样一段。
fn split_span((start, end): Span, max: u64) -> Vec<Span> {
    let len = end.saturating_sub(start);
    cut_spans(start, end, len.div_ceil(max))
}

/// 从缺口区间里扣掉"有人管"的区间，剩下没人管的（升序、互不相接）。
fn unowned(gaps: Vec<Span>, mut owned: Vec<Span>) -> Vec<Span> {
    owned.sort_unstable();
    let mut out = Vec::new();
    for (g0, g1) in gaps {
        let mut cur = g0;
        for &(s, e) in &owned {
            if e <= cur || s >= g1 {
                continue; // 不相交
            }
            if s > cur {
                out.push((cur, s.min(g1)));
            }
            cur = cur.max(e);
            if cur >= g1 {
                break;
            }
        }
        if cur < g1 {
            out.push((cur, g1));
        }
    }
    out
}

/// 问一圈机器人拿第一手状态；超时/退出的机器人这轮当不存在。
async fn ask_robots(handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>]) -> Vec<Option<RobotReport>> {
    let mut asks = Vec::with_capacity(handles.len());
    for h in handles {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if h.send(RobotMsg::Probe(tx)).is_ok() {
            asks.push(rx);
        } else {
            asks.push(tokio::sync::oneshot::channel::<RobotReport>().1);
        }
    }
    let mut out = Vec::with_capacity(asks.len());
    for rx in asks {
        out.push(
            tokio::time::timeout(Duration::from_millis(ASK_TIMEOUT_MS), rx)
                .await
                .ok()
                .and_then(|r| r.ok()),
        );
    }
    out
}

/// 派发器：问一圈机器人拿第一手速度/在途，按三式 ECT 取最小派片。返回是否真派出了一片。
/// ect(空闲)=片÷速度+T2；ect(忙碌)=(片+在途)÷速度+T2；ect(新建)=片÷速度+T1+T2。
async fn dispatch_free(
    table: &Arc<Mutex<TaskTable>>,
    handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>],
    log: &LogFn,
) -> bool {
    // 回队：从在途摘掉、塞回队首（派发失败/无人接单共用）。
    fn requeue(table: &Arc<Mutex<TaskTable>>, span: Span) {
        let mut t = table.lock().unwrap();
        t.in_transit.retain(|s| *s != span);
        t.pending.push_front(span);
    }
    // 先弹后发：片在这一刻就从队首摘走——和来源线程领起步片是同一把锁、同一个队首，弹出即独占。
    // 队列里有片就派，不分起步片/切尾片/回队片：等"起步片领完"再开工的话，
    // 任何一个来源在领片前死掉，它的起步片就永远留在队首，整个派发器跟着瘫痪。
    let span = {
        let mut t = table.lock().unwrap();
        if t.cancel || t.streaming {
            return false;
        }
        let Some(span) = t.pending.pop_front() else {
            return false;
        };
        // 问机器人回执的这几毫秒里它不在队列也不在名单上：对账时要算"有人负责"，免得被重复派。
        t.in_transit.push(span);
        span
    };
    let piece = span.1.saturating_sub(span.0);
    let reports = ask_robots(handles).await;
    enum Pick {
        Chan(usize, u64),
        New(usize),
    }
    let total_chans: usize = reports
        .iter()
        .flatten()
        .map(|r| r.chans.len())
        .sum();
    let mut best: Option<(f64, Pick)> = None;
    for (i, rep) in reports.iter().enumerate() {
        let Some(rep) = rep else { continue };
        if rep.dying {
            continue;
        }
        let dialing = rep.chans.iter().any(|c| c.state == ChanState::Dial);
        // 速度是来源级（机器人起跑3s记下），本来源所有通道共用；没速度(0)的来源不参选。
        let src_speed = rep.speed;
        if src_speed <= 0.0 {
            continue;
        }
        for c in &rep.chans {
            let ect = match c.state {
                ChanState::Dial => continue,
                ChanState::Idle => {
                    if !c.spans.is_empty() {
                        continue;
                    }
                    piece as f64 / src_speed + rep.t2_ms as f64
                }
                ChanState::Busy => {
                    if c.spans.len() != 1 {
                        continue;
                    }
                    (piece as f64 + c.in_flight as f64) / src_speed + rep.t2_ms as f64
                }
            };
            if best.as_ref().map_or(true, |(e, _)| ect < *e) {
                best = Some((ect, Pick::Chan(i, c.id)));
            }
        }
        // 坏连接连到上限的来源不再新开通道（已有通道照常参选）。
        if !dialing && total_chans < MAX_K && rep.duds < MAX_DUDS {
            let ect = piece as f64 / src_speed + (rep.t1_ms + rep.t2_ms) as f64;
            if best.as_ref().map_or(true, |(e, _)| ect < *e) {
                best = Some((ect, Pick::New(i)));
            }
        }
    }
    let Some((_, pick)) = best else {
        // 没人能接：原样塞回队首，等下一轮。
        requeue(table, span);
        return false;
    };
    let label_of = |i: usize| {
        reports[i]
            .as_ref()
            .map(|r| r.label.clone())
            .unwrap_or_default()
    };
    let (i, target, logmsg) = match pick {
        Pick::Chan(i, chan_id) => (
            i,
            DispatchTarget::Channel(chan_id),
            format!("[派发] 片 [{}, {}) → {} 通道#{}", span.0, span.1, label_of(i), chan_id),
        ),
        Pick::New(i) => (
            i,
            DispatchTarget::NewChannel,
            format!("[扩容] 片 [{}, {}) 新建通道 → {}", span.0, span.1, label_of(i)),
        ),
    };
    if handles[i].send(RobotMsg::Dispatch(DispatchMsg { span, target })).is_ok() {
        // 同一来源的消息先进先出：机器人回下一条回执之前必已把这片记进名单。
        table.lock().unwrap().in_transit.retain(|s| *s != span);
        (log)(&logmsg);
        true
    } else {
        // 机器人已退出：片退回队首，等下一轮派给别人。
        requeue(table, span);
        false
    }
}

/// 加速器：待派队列空了（没活可派）而快通道闲着，就把慢通道的尾巴切下来派给快通道。
/// 不淘汰来源——派发器按 ECT 自然选快的；慢来源留着，靠切尾把它的在途压到 ECT=0.9s。
/// 切尾只是把通道当前片的终点改小：通道写到新终点就退场，尾段从此没人负责，
/// 主流程对账看见就切成片重新派。这里不回收、不算尾巴、不切片。每轮队列清空后都可再触发。
async fn accelerate(
    table: &Arc<Mutex<TaskTable>>,
    handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>],
    log: &LogFn,
) {
    let reports = ask_robots(handles).await;

    // 空闲通道所属来源的现速：切下来的尾段得有明显更快的通道接，这一刀才值得下。
    // 收尾时常常只剩慢源的通道空着：切了派回慢源、0.9s 后再切，几 KB 几 KB 地原地打转（实测卡死在 99.9%）。
    let idle_speeds: Vec<f64> = reports
        .iter()
        .flatten()
        .filter(|r| !r.dying && r.chans.iter().any(|c| c.state == ChanState::Idle))
        .map(|r| r.speed)
        .filter(|v| *v > 0.0)
        .collect();
    let live = |r: &&RobotReport| !r.dying;
    if idle_speeds.is_empty() {
        let busy: Vec<String> = reports
            .iter()
            .flatten()
            .filter(live)
            .flat_map(|r| r.chans.iter().filter(|c| c.state == ChanState::Busy).map(move |c| format!("{}#{}", r.label, c.id)))
            .collect();
        if !busy.is_empty()
            && crate::server::mitm::quiet::first_time("accel-no-idle", &busy.join(","))
        {
            (log)(&format!("[加速器] 队列已空, 但没有空闲通道接活, 不切: {}", busy.join(", ")));
        }
        return;
    }

    // 每个 Busy 通道：ECT>1.5s 才切，留 0.9s 的活。
    let keep_ms = 900.0f64; // 留 0.9s 的活
    let cut_over_ms = 1500.0f64; // ECT 超过 1.5s 才切
    let mut cuts = 0usize;
    // 没下刀的原因（只用于排查：同样的原因组合只打一行）。
    let mut why: Vec<String> = Vec::new();
    for (src_i, rep) in reports.iter().enumerate() {
        let Some(rep) = rep else { continue };
        if !live(&rep) {
            continue;
        }
        let speed = rep.speed;
        for c in rep.chans.iter().filter(|c| c.state == ChanState::Busy) {
            let who = format!("{}#{}", rep.label, c.id);
            if speed <= 0.0 {
                why.push(format!("{who} 来源速度未知(最近 2s 没到货)"));
                continue;
            }
            // 这条通道自己的速率（有 ≥OWN_RATE_MIN_SPAN 历史才采信，没有就退回来源级速度）。
            let own = c.own_rate.unwrap_or(speed);
            // 判据一：按来源速度算 ECT>1.5s；判据二：按自身速率算剩余要 >OWN_CUT_MS。
            // 判据二是给"同源里有快通道、自己却在龟速爬"的连接准备的——来源级速度看不出它。
            let slow = c.in_flight as f64 / speed > cut_over_ms
                || (c.own_rate.is_some() && c.in_flight as f64 / own > OWN_CUT_MS);
            if !slow {
                continue;
            }
            // 得有 ≥CUT_FASTER 倍速、且不是龟速的空闲通道接这条尾巴，否则不切（让它自己下完反而快）。
            if !idle_speeds
                .iter()
                .any(|&v| v >= CUT_FASTER * own && v >= CUT_FLOOR)
            {
                why.push(format!("{who} 没有明显更快的空闲通道(自身速率 {own:.0} B/ms)"));
                continue;
            }
            let Some(&(start, end)) = c.spans.first() else {
                continue;
            };
            // 切点 = 盘上已盖到哪 + 留 0.9s 的活（按这条通道自己的速率算）。
            let new_end = cache::covered_run_end(start) + (keep_ms * own) as u64;
            if new_end >= end {
                continue;
            }
            let _ = handles[src_i].send(RobotMsg::CutTail {
                chan_id: c.id,
                start,
                new_end,
            });
            cuts += 1;
        }
    }
    if cuts == 0 {
        if !why.is_empty() && crate::server::mitm::quiet::first_time("accel-nocut", &why.join(",")) {
            (log)(&format!("[加速器] 队列已空, 没下刀: {}", why.join("; ")));
        }
        return;
    }
    table.lock().unwrap().last_cut_at = Some(Instant::now());
    (log)(&format!(
        "[加速器] 队列已空, {cuts} 通道 ECT>1.5s, 各留 0.9s 的活后切尾"
    ));
}

/// 新的分段编排入口。
pub(crate) async fn run(url: &str, path: &str, log: &LogFn) -> Result<(), String> {
    TOTAL_DONE.store(0, Ordering::Relaxed);
    // UI 速度采样：100ms 一拍读 TOTAL_DONE，速度 = 相邻两拍差值 ÷ 实际经过时间；随 SamplerGuard 析构掐掉。
    let _ui = SamplerGuard(tokio::spawn(async move {
        let mut prev = TOTAL_DONE.load(Ordering::Relaxed);
        let mut at = Instant::now();
        loop {
            tokio::time::sleep(UI_TICK).await;
            let now_at = Instant::now();
            let elapsed = now_at.duration_since(at).as_secs_f64();
            let now = TOTAL_DONE.load(Ordering::Relaxed);
            let speed = (now.saturating_sub(prev) as f64 / elapsed.max(0.001)) as u64;
            prev = now;
            at = now_at;
            set_status(|s| {
                s.speed = speed;
                s.done = now;
                if s.total > 0 {
                    s.percent = now as f64 / s.total as f64 * 100.0;
                }
            });
        }
    }));

    // 清旧残留：断点只认本次（探测数据不写盘，分片从 0 起）。
    // 新任务开始：清掉上一任务的落盘状态（断点只认本次）。
    cache::begin();

    let table = Arc::new(Mutex::new(TaskTable::new()));
    let sources = collect_sources(url);
    if probe::has_token(url) {
        (log)("[下载器] 链接带 token, 只走直连");
    }
    // 每个机器人一条电话线：run 本地持有发送口集合，交派发器/加速器/UI，不进表。
    let mut robot_txs: Vec<tokio::sync::mpsc::UnboundedSender<RobotMsg>> = Vec::new();
    let mut robot_rxs: Vec<tokio::sync::mpsc::UnboundedReceiver<RobotMsg>> = Vec::new();
    for _ in sources.iter() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        robot_txs.push(tx);
        robot_rxs.push(rx);
    }
    {
        let mut t = table.lock().unwrap();
        // spawn 前先按来源数登记，避免主循环首拍 worker 还没建连就误判全灭。
        t.alive_workers = sources.len();
    }
    set_status(|s| {
        s.stage = "探测大小".to_string();
        s.channels = Vec::new();
    });
    // 全量上板：一开始所有来源都出现，标"建连中"——表示全量建线程。
    // 之后建连成功的由主循环逐拍更新明细；失败的由 AliveGuard 从面板移除。
    for (label, _) in sources.iter() {
        ui_upsert(label, label, 0, Vec::new(), "建连中");
    }

    let mut handles = Vec::new();
    for ((label, kind), rx) in sources.into_iter().zip(robot_rxs.into_iter()) {
        let t = table.clone();
        let log = log.clone();
        let save_dir = path.to_string();
        handles.push(tokio::spawn(async move {
            source_worker(label, kind, save_dir, rx, t, log).await;
        }));
    }
    // 声明在前、析构在后：先让 WorkerGuard 掐掉来源线程，再封存缓存、删临时文件夹。
    let _tmp = TmpGuard;
    let _guard = WorkerGuard(handles);

    // 主流程（含派发器）：事件驱动——片回队/来源状态变化敲钟即醒派片；200ms 一拍只管面板与收尾判定。
    let mut ticker = tokio::time::interval(Duration::from_millis(200));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_done = 0u64;
    let mut no_progress = 0u32;
    let mut last_sweep = Instant::now();
    let mut seen_orphan = 0u64;
    let mut last_wait_log = Instant::now();
    loop {
        let bell = table.lock().unwrap().bell.clone();
        tokio::select! {
            _ = ticker.tick() => {}
            _ = bell.notified() => {}
        }
        if cancelled() {
            table.lock().unwrap().cancel = true;
            set_status(|s| {
                s.running = false;
                s.stage = "已取消".to_string();
            });
            return Ok(());
        }
        let streaming = table.lock().unwrap().streaming;
        if !streaming {
            // 切片：总长定案 + 胜者已产生（收到首字节）就切，不等探路片收满。
            // 探路片只是一片普通区间：赢家慢（收 512KB 要好几秒）别人干等，赢家中途死了更是全场卡死（实测）。
            // 现在探路片在名单上，切完片各来源立刻开工；它没收满的部分由对账补。
            // 同时关掉探路识别：此后不会再有区间被当成探路片。
            {
                let mut t = table.lock().unwrap();
                if !t.streaming && !t.spans_ready && t.total.is_some() && t.first_win {
                    let total = t.total.unwrap();
                    let alive = t.alive_workers;
                    let spans = plan_spans_with_head(total, alive, t.head_len);
                    let n = spans.len();
                    t.pending = spans.into();
                    t.spans_ready = true;
                    (log)(&format!(
                        "[下载器] 总 {total}B, {} 个存活来源按来源数均分 {} 片",
                        alive, n
                    ));
                }
            }
            // 派发器（主流程）：待派队列里有片就问一圈机器人按 ECT 派给最快的通道。
            // 连续派到没得派为止：一片一片等下一拍（200ms）的话，几十片光派发就要好几秒。
            while dispatch_free(&table, &robot_txs, &log).await {}
        }
        let reports = ask_robots(&robot_txs).await;
        let (stream_done, stream_error, stream_written, spans_ready, alive, total) = {
            let t = table.lock().unwrap();
            (
                t.stream_done,
                t.stream_error.clone(),
                t.stream_written,
                t.spans_ready,
                t.alive_workers,
                t.total.unwrap_or(0),
            )
        };
        let done = TOTAL_DONE.load(Ordering::Relaxed);
        set_status(|s| {
            s.total = total;
            // done/percent 由 100ms 采样任务持续刷新（数据源同为 TOTAL_DONE），这里只管总量与阶段。
            s.stage = if streaming || total > 0 { "下载中" } else { "探测大小" }.to_string();
        });
        // 面板明细：拿到 report 的来源按稳定键更新（显示名用 report.label，通道逐条列已下/要下）。
        // 没 report 的（还在建连）保留初始"建连中"行；线程退出的由 AliveGuard 移除。
        // 已下架的来源会留在善后循环里继续回执，这里必须跳过，否则会把刚删掉的行又加回来。
        for rep in reports.iter().flatten() {
            if rep.dying {
                continue;
            }
            let chans: Vec<ChanInfo> = rep
                .chans
                .iter()
                .map(|c| ChanInfo {
                    id: c.id,
                    done: c.done,
                    want: c.want,
                })
                .collect();
            ui_upsert(&rep.panel_key, &rep.label, rep.done, chans, "");
        }
        // 加速器：待派队列空了（没活可派）且在场来源都报了起跑3s ok 才启动——
        // 快通道闲着、慢通道攥着大片，正是该切尾的时候。
        // 在场 = 还活着、有回执、且手上有活（忙碌/拨号中的通道）或已就绪的来源；已下架/没回执的不算。
        // 手上没活又没速度的来源永远报不了 ok（没片就没测速轴），不算在场，不能让它们卡住触发器。
        if !streaming {
            let fire = {
                let t = table.lock().unwrap();
                let cooled = t
                    .last_cut_at
                    .map_or(true, |at| at.elapsed() >= CUT_COOLDOWN);
                let idle = t.pending.is_empty();
                let present: Vec<&RobotReport> = reports
                    .iter()
                    .flatten()
                    .filter(|r| !r.dying)
                    .filter(|r| {
                        r.speed_ready || r.chans.iter().any(|c| c.state != ChanState::Idle)
                    })
                    .collect();
                let waiting: Vec<&str> = present
                    .iter()
                    .filter(|r| !r.speed_ready)
                    .map(|r| r.label.as_str())
                    .collect();
                // 没触发时留下线索：在等谁就绪。最多 2s 一行，免得来源一个个报 ok 时刷屏。
                if cooled && idle && !waiting.is_empty() && last_wait_log.elapsed() >= Duration::from_secs(2) {
                    last_wait_log = Instant::now();
                    let why = waiting.join(", ");
                    (log)(&format!("[加速器] 队列已空, 等待就绪: {why}"));
                }
                cooled && idle && !present.is_empty() && waiting.is_empty()
            };
            if fire {
                accelerate(&table, &robot_txs, &log).await;
            }
        }
        if streaming {
            if stream_done {
                if let Some(e) = stream_error {
                    return Err(e);
                }
                set_status(|s| {
                    s.running = false;
                    s.stage = "完成".to_string();
                    s.done = stream_written;
                    s.total = if total > 0 { total } else { stream_written };
                    s.percent = 100.0;
                    for c in s.channels.iter_mut() {
                        c.alive = false;
                    }
                });
                return Ok(());
            }
        } else if spans_ready && total > 0 {
            if cache::is_complete() {
                break;
            }
            // 对账：有通道退场/被切（退场计数变了）立刻对一次，另外每 SWEEP_EVERY 兜底对一次；
            // 只在待派队列空时做（队列里有片就先派）。把"盘上没盖住、又没人负责"的区间切成片塞回队列。
            // 这是唯一的"回队"途径：通道退场/被切/来源下架都不交片，只要名单里没了、盘上又没盖住，这里就补。
            let (seq, idle) = {
                let t = table.lock().unwrap();
                (t.orphan_seq, t.pending.is_empty())
            };
            if idle && (seq != seen_orphan || last_sweep.elapsed() >= SWEEP_EVERY) {
                seen_orphan = seq;
                last_sweep = Instant::now();
                let n = sweep_gaps(&table, &reports);
                if n > 0 {
                    (log)(&format!("[对账] {n} 片没人负责, 已塞回待派队列"));
                }
            }
        }
        if done > last_done {
            last_done = done;
            no_progress = 0;
        } else {
            no_progress += 1;
        }
        if alive == 0 {
            return Err(format!("所有来源退出, 进度停在 {done}/{total}B"));
        }
        if no_progress >= NO_PROGRESS_ROUNDS {
            table.lock().unwrap().cancel = true;
            return Err(format!("长时间无进展（落盘停在 {done}B）"));
        }
    }

    // 收尾：必须已盖满；把临时文件放到目标位置。临时文件夹由 TmpGuard 在退出时整个删掉。
    let (total, name) = {
        let t = table.lock().unwrap();
        (t.total.unwrap(), t.name.clone())
    };
    let full_path = target_path_named_or_url(path, url, name.as_deref())?;
    let written = cache::finish(&full_path)?;
    (log)(&format!("[下载器] 完成: {} ({written}B)", full_path.display()));
    set_status(|s| {
        s.running = false;
        s.stage = "完成".to_string();
        s.done = total;
        s.percent = 100.0;
        for c in s.channels.iter_mut() {
            c.alive = false;
        }
    });
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download_worker.rs"]
mod tests;
