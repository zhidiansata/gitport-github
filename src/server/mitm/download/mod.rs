//! 独立下载器：多来源 h1.1 编排——每来源一个协调线程，探路按响应头分流：206 分段、200 单源流式写到底。
//! 206 = 待派区间队列 + ECT 派发器发指令 + 来源协调线程管通道子任务（通道常驻连接复用）；meter 时间轴驱动自适应警报，异常来源下架、未完成区间回队重派。

pub(crate) mod cache;
pub(crate) mod channel;
pub(crate) mod probe;
pub(crate) mod worker;

use crate::server::upstream::{self};
use channel::ChanState;
use worker::SourceKind;
use crate::util::LogFn;
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// 显示采样周期：速度与进度按这个节奏刷新。
const UI_TICK: Duration = Duration::from_millis(100);
/// 单请求响应头预算。实测正常镜像 ≤2.5s、慢的 6~7.5s；等 20s 只会让最后一片攥在慢连接手里。
pub(crate) const HEAD_BUDGET: Duration = Duration::from_secs(8);
/// 全任务并发通道硬上限。
pub(crate) const MAX_K: usize = 32;
/// 单个来源的对外状态（UI 一来源一行：累计已下/负责总字节 + 通道数 + 来源速度）。
#[derive(Clone, Serialize)]
pub struct ChannelInfo {
    /// 面板稳定键（label0，直连不带 IP）。
    pub key: String,
    pub label: String,
    pub done: u64,
    pub alive: bool,
    /// 本轮分配到该来源的总字节（名下所有通道 want 之和）。
    pub want: u64,
    /// 名下通道条数。
    pub chan_count: usize,
    /// 来源当前速度（字节/秒；忙时实时，空闲保留上次值）。
    pub speed: u64,
    /// 状态文字（建连中/下载中/失败原因）。
    pub reason: String,
}

/// 下载任务对外状态（webui 查进度）。
#[derive(Clone, Serialize)]
pub struct DownloadStatus {
    pub running: bool,
    pub stage: String,
    pub url: String,
    pub total: u64,
    pub done: u64,
    pub percent: f64,
    /// 总速度（字节/秒，各通道 4 秒窗口实际产出之和）。
    pub speed: u64,
    pub channels: Vec<ChannelInfo>,
    pub error: String,
}

impl Default for DownloadStatus {
    fn default() -> Self {
        Self {
            running: false,
            stage: "空闲".to_string(),
            url: String::new(),
            total: 0,
            done: 0,
            percent: 0.0,
            speed: 0,
            channels: Vec::new(),
            error: String::new(),
        }
    }
}

static STATUS: OnceLock<Mutex<DownloadStatus>> = OnceLock::new();
fn status_slot() -> &'static Mutex<DownloadStatus> {
    STATUS.get_or_init(|| Mutex::new(DownloadStatus::default()))
}

/// 总落盘字节（含首片）——恒等于账本 done，独立采样任务读它算速度与进度。
pub(crate) static TOTAL_DONE: AtomicU64 = AtomicU64::new(0);

/// run() 存活期间挂着 UI 速度采样任务，任何 return 都随 Drop 掐掉。
pub(crate) struct SamplerGuard(tokio::task::JoinHandle<()>);
impl Drop for SamplerGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 查当前下载进度。
pub fn status() -> DownloadStatus {
    status_slot().lock().unwrap().clone()
}

fn set_status(f: impl FnOnce(&mut DownloadStatus)) {
    let mut g = status_slot().lock().unwrap();
    f(&mut g);
}

/// 面板来源登记/更新：按 key 找到则更新（累计+负责字节+通道数+速度+状态），否则追加；一个来源一行，重复 label 覆盖、不产生重复项。
pub(crate) fn ui_upsert(
    key: &str,
    label: &str,
    done: u64,
    want: u64,
    chan_count: usize,
    speed: u64,
    reason: &str,
) {
    set_status(|s| {
        if let Some(row) = s.channels.iter_mut().find(|c| c.key == key) {
            row.label = label.to_string();
            row.done = done;
            row.want = want;
            row.chan_count = chan_count;
            row.speed = speed;
            row.reason = reason.to_string();
            row.alive = reason.is_empty();
        } else {
            s.channels.push(ChannelInfo {
                key: key.to_string(),
                label: label.to_string(),
                done,
                alive: reason.is_empty(),
                want,
                chan_count,
                speed,
                reason: reason.to_string(),
            });
        }
    });
}

/// 面板来源移除：线程退出/失败时彻底从面板删掉这一行。
pub(crate) fn ui_remove(key: &str) {
    set_status(|s| s.channels.retain(|c| c.key != key));
}

/// Range 惯例：to 为开区间端点；全部 Range 请求（续传/探测/首包胜出）由此一处出。
pub(crate) fn range_req(
    url: &str,
    from: u64,
    to: u64,
) -> Result<hyper::Request<upstream::BoxBody>, String> {
    upstream::get_range(url, from, to.saturating_sub(1), std::iter::empty())
}

/// 从 URL 取 host（authority 原样含端口；无 scheme 的裸串回退按 `/` 切首段）。
fn host_of(url: &str) -> String {
    match http::Uri::try_from(url) {
        Ok(u) => u
            .authority()
            .map(|a| a.as_str().to_string())
            .unwrap_or_default(),
        Err(_) => url.split('/').next().unwrap_or_default().to_string(),
    }
}

/// 建好文件夹拼上名字；同名已存在自动加 ` (n)` 后缀，绝不静默覆盖。
fn target_path_named(dir: &str, name: &str) -> Result<std::path::PathBuf, String> {
    let folder = std::path::Path::new(dir);
    std::fs::create_dir_all(folder).map_err(|e| format!("创建保存文件夹失败: {e}"))?;
    let first = folder.join(name);
    if !first.exists() {
        return Ok(first);
    }
    let (stem, ext) = match name.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() && !e.is_empty() => (s, format!(".{e}")),
        _ => (name, String::new()),
    };
    for n in 1..=999 {
        let candidate = folder.join(format!("{stem} ({n}){ext}"));
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    Err("同名文件过多(999 个)，请换保存目录".to_string())
}

/// 从 URL 末尾取文件名；剥查询串、只留最后一段（'/' 或 '\' 之后）、空名兜底。
fn file_name_of(url: &str) -> String {
    url.split('?')
        .next()
        .unwrap_or(url)
        .rsplit(['/', '\\'])
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("download.bin")
        .to_string()
}

/// 落盘文件名：服务器给了名字（Content-Disposition）就优先用，没有才退回 URL 末段；release-assets 这类签名 URL 末段是 UUID，必须靠服务器名才能落出带后缀的正确文件名。
fn target_path_named_or_url(
    dir: &str,
    url: &str,
    name: Option<&str>,
) -> Result<std::path::PathBuf, String> {
    match name {
        Some(n) => target_path_named(dir, n),
        None => target_path_named(dir, &file_name_of(url)),
    }
}

/// 从 Content-Disposition 的 filename 取名字（无则 None）；filename*（RFC 5987，百分号编码）优先于 filename；只留最后一段，防镜像塞路径。
pub(crate) fn disposition_name(headers: &hyper::HeaderMap) -> Option<String> {
    let cd = headers
        .get(http::header::CONTENT_DISPOSITION)?
        .to_str()
        .ok()?;
    let mut plain: Option<String> = None;
    for part in cd.split(';') {
        let part = part.trim();
        let starred = part.strip_prefix("filename*=");
        let raw = starred.or_else(|| part.strip_prefix("filename="));
        let Some(raw) = raw else { continue };
        let mut name = raw.trim().trim_matches('"').to_string();
        if starred.is_some() {
            // RFC 5987：charset'lang'percent-encoded，取最后一个引号后的编码段（无 lang 标签时是两个连续引号）。
            if let Some((_, encoded)) = name.rsplit_once('\'') {
                name = percent_encoding::percent_decode_str(encoded)
                    .decode_utf8_lossy()
                    .into_owned();
            }
        }
        let name = name
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or("")
            .trim()
            .trim_matches('"');
        if !name.is_empty() && name != "." && name != ".." {
            if starred.is_some() {
                return Some(name.to_string());
            }
            plain.get_or_insert(name.to_string());
        }
    }
    plain
}

/// 派发器/加速器问机器人的回执超时（与主循环一拍对齐）。
const ASK_TIMEOUT_MS: u64 = 200;
/// 主循环无进展判失败的时间窗：落盘字节 60s 不动即判失败（按真实时间，与唤醒次数无关）。
const NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(60);
/// 静默超时/拨号失败的来源冷却期：期间派发器跳过该来源，出货或到期解封。
const COOL_MS: Duration = Duration::from_secs(3);
/// 对账补缺口时的切片上限：没人管的大段切成不超过这么大的片再派，收尾时才有多条通道并行接手。
const SWEEP_PIECE: u64 = 2 * 1024 * 1024;
/// 加速器触发：起跑 3 秒后做一次全局再平衡（只切一轮，之后退场）。
const ACCEL_TRIGGER: Duration = Duration::from_secs(3);
/// 切尾门槛：忙碌通道剩余工作量超过 2 秒才切（切后留 0.9 秒，切出量天然 ≥1.1 秒）。
const CUT_OVER_MS: f64 = 2000.0;
/// 切尾后每条通道保留的工作量（按自身速率折算）。
const KEEP_MS: f64 = 900.0;
/// 切尾后保留的 0.9 秒留量之外，通道在冷却期内还会继续下，切出下限按 1.1 秒兜底（防细切）。
const CUT_MIN_MS: f64 = 1100.0;
/// 通道自身速率的最短采信时长：刚开始那一下的速率不算数（可能只是开头一个突发）。
const OWN_RATE_MIN_SPAN: Duration = Duration::from_secs(1);
/// 兜底清扫的间隔：队列空着时每隔这么久对一次账（覆盖表 vs 队列 + 各通道手上的片）。
const SWEEP_EVERY: Duration = Duration::from_secs(1);
/// 字节区间 (起点, 终点)；带着完整起止一路走，回队原样推回。
pub(crate) type Span = (u64, u64);

/// 派发器 → 来源机器人的指令。
pub(crate) struct DispatchMsg {
    span: Span,
    target: DispatchTarget,
}

pub(crate) enum DispatchTarget {
    NewChannel,
    Channel(u64),
}

/// 派发器/加速器 → 机器人的消息：派片指令 / 询问第一手状态 / 切尾；通道子任务 → 机器人的记账消息也走这条线（DialOk/SpanStart/Data/SpanDone）。
pub(crate) enum RobotMsg {
    Dispatch(DispatchMsg),
    /// 回执口：机器人现查自己的状态塞回去。
    Probe(tokio::sync::oneshot::Sender<RobotReport>),
    /// 加速器切尾：把本机器人某通道当前片的终点缩到 new_end。回执带**实际切下的尾段**（机器人按已落盘位置校准，可能比计划短或为空）；
    /// 切成功的尾段由加速器拆片重派（不再走对账，防双派）；没切到（已换片/完成/已写过头）无孤儿，区间归属不变。
    CutTail {
        chan_id: u64,
        start: u64,
        new_end: u64,
        reply: tokio::sync::oneshot::Sender<Option<Span>>,
    },
    /// 通道→机器人记账：拨号成功，置 Idle、记 t1；带建连端点（首条通道就绪时据此更新面板名/建连日志）。
    DialOk {
        chan_id: u64,
        t1_ms: u64,
        endpoint: String,
    },
    /// 通道→机器人记账：领片（置 Busy、重置本片计时）；续传校正在途时重发一条。
    SpanStart { chan_id: u64, in_flight: u64 },
    /// 通道→机器人记账：每帧到货（done/recent 窗口/通道累计/首帧时刻/坏连接清零/探路胜者仲裁）。
    Data {
        chan_id: u64,
        n: u64,
        in_flight: u64,
        first: bool,
    },
    /// 通道→机器人记账：片完（划掉这片、置 Idle、在途清零、记 t2、敲钟）。
    SpanDone {
        chan_id: u64,
        t2_ms: Option<u64>,
    },
    /// 通道子任务自主切尾：降速确认后把尾部交还系统重派（机器人划名单 + 对账重派；终点原子由子任务自改）。
    TailOrphan { chan_id: u64, span: Span },
}

/// 单条通道的回执快照：报通道自身状态，来源级速度归机器人；own_rate 是这条通道自己的实际速率。
#[derive(Clone)]
pub(crate) struct ChanReport {
    id: u64,
    state: ChanState,
    in_flight: u64,
    spans: Vec<Span>,
    want: u64,
    /// 这条通道在当前片上的实际速率 B/ms（本片字节 ÷ 自本片首字节以来的时间）；不足 OWN_RATE_MIN_SPAN 的历史不予采信，记 None。
    own_rate: Option<f64>,
}

/// 机器人回执：被问时现查现回，不读任何共享表里的来源状态。
#[derive(Clone)]
pub(crate) struct RobotReport {
    label: String,
    /// 面板稳定键（label0，直连不带 IP）——初始上板与后续更新用同一个键。
    panel_key: String,
    dying: bool,
    done: u64,
    t1_ms: u64,
    t2_ms: u64,
    /// 来源级速度 B/ms：最近到货现算（见 RobotState::live_speed），空闲时为上次测得值。
    speed: f64,
    /// 来源是否处于冷却期（静默超时/拨号失败后，出货或到期解封）：派发器跳过。
    cooling: bool,
    chans: Vec<ChanReport>,
}
/// 探路态：探路通道写、主流程读（切初始区间、流式收尾判定）。
impl ProbeState {
    fn new() -> Self {
        Self {
            probe_won: None,
            total: None,
            name: None,
            head_len: 0,
            stream_done: false,
            stream_error: None,
            stream_written: 0,
        }
    }
}

pub(crate) struct ProbeState {
    /// 胜出通道 id（胜者的探路通道收到第一个数据帧时登记）：其余探路通道见有人胜出且非己即自毁；
    /// 胜者一产生主循环就切片（不等探路片收满）：探路片只是一片普通区间，赢家中途死了由对账补。
    pub(crate) probe_won: Option<u64>,
    /// 探大小定案的总长（None = 没定案）。
    pub(crate) total: Option<u64>,
    /// 服务器给的文件名。
    pub(crate) name: Option<String>,
    /// 探路片落盘字节数（切初始区间时首片要盖住这段）。
    pub(crate) head_len: u64,
    /// 流式线程是否已收工（成功或失败）。
    pub(crate) stream_done: bool,
    /// 流式失败原因。
    pub(crate) stream_error: Option<String>,
    /// 流式成功落盘字节。
    pub(crate) stream_written: u64,
}

/// 取消/模式/生命周期态：原子，热路径无锁读写（通道帧循环每拍都要看）。
pub(crate) struct CancelState {
    /// 取消/收尾信号。
    pub(crate) cancel: AtomicBool,
    /// 流式模式：探路发现 200 不支持 Range，单源写到底；其他来源通道据此自毁。
    pub(crate) streaming: AtomicBool,
    /// 还在跑的来源任务数（机器人退出自减，主流程切片读）。
    pub(crate) alive_workers: AtomicUsize,
    /// 孤儿钟旗：机器人通道退场/被切置位 + 敲钟，主流程对账后清零。
    pub(crate) orphan_flag: AtomicBool,
}

impl CancelState {
    pub(crate) fn new(alive_workers: usize) -> Self {
        Self {
            cancel: AtomicBool::new(false),
            streaming: AtomicBool::new(false),
            alive_workers: AtomicUsize::new(alive_workers),
            orphan_flag: AtomicBool::new(false),
        }
    }
}

/// 取消/已切流式快照：各处自毁判定共用的单一问句。
pub(crate) fn stopped(cs: &CancelState) -> bool {
    cs.cancel.load(Ordering::Relaxed) || cs.streaming.load(Ordering::Relaxed)
}

/// 调度态：主流程 run() 的局部变量，不再共享——待派队列/派发途中/切片就绪/切尾冷却。
/// 机器人不再碰它：拒单/退场只置孤儿旗敲钟，主流程对账把没人负责的区间切回队列（唯一的回队途径）。
struct DispatchState {
    pending: VecDeque<Span>,
    /// 弹出后、派出确认前的片：对账时算"有人负责"，免得派发途中被重复回队。
    in_transit: Vec<Span>,
    spans_ready: bool,
    last_cut_at: Option<Instant>,
}

impl DispatchState {
    fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            in_transit: Vec::new(),
            spans_ready: false,
            last_cut_at: None,
        }
    }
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
/// run() 存活期间挂着所有来源协调线程，返回即 abort；各来源的通道子任务随 JoinSet 一起中止。
struct WorkerGuard(Vec<tokio::task::JoinHandle<()>>);
impl Drop for WorkerGuard {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

/// 临时文件夹守卫：run() 任何一条路径退出（完成/失败/取消）都封存缓存、删掉整个临时文件夹；声明在 WorkerGuard 之前，保证来源线程先被掐掉再删。
struct TmpGuard;
impl Drop for TmpGuard {
    fn drop(&mut self) {
        let dir = cache::tmp_dir();
        cache::seal();
        let _ = std::fs::remove_dir_all(dir);
    }
}
/// 对账：覆盖表里没盖住的区间，扣掉待派队列、派发途中、和所有通道手上登记的片，剩下的就是"没人管"的——切成片塞回待派队列，返回塞回去的片数。
/// 这是唯一的"回队"途径：通道退场/被切/来源下架都不交片，只要名单里没了、盘上又没盖住，这里就补。
fn sweep_gaps(dsp: &mut DispatchState, bell: &tokio::sync::Notify, reports: &[Option<RobotReport>]) -> usize {
    let gaps = cache::gaps();
    if gaps.is_empty() {
        return 0;
    }
    let mut owned: Vec<Span> = dsp
        .pending
        .iter()
        .chain(dsp.in_transit.iter())
        .copied()
        .collect();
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
    for s in &pieces {
        dsp.pending.push_back(*s);
    }
    bell.notify_one();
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
/// 已退出的机器人 send 必失败，当场记 None；活源并行等待、统一 200ms 截止——单个慢源不拖累整轮。
async fn ask_robots(handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>]) -> Vec<Option<RobotReport>> {
    let mut out = vec![None; handles.len()];
    let mut live = Vec::with_capacity(handles.len());
    for (i, h) in handles.iter().enumerate() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if h.send(RobotMsg::Probe(tx)).is_ok() {
            live.push((i, rx));
        }
    }
    let waits = live.into_iter().map(|(i, rx)| async move {
        (
            i,
            tokio::time::timeout(Duration::from_millis(ASK_TIMEOUT_MS), rx)
                .await
                .ok()
                .and_then(|r| r.ok()),
        )
    });
    for (i, rep) in futures_util::future::join_all(waits).await {
        out[i] = rep;
    }
    out
}

/// 派发器：问一圈机器人拿第一手速度/在途，按三式 ECT 取最小派片，返回是否真派出了一片。
/// ect(空闲)=片÷速度+T2；ect(忙碌)=(片+在途)÷速度+T2；ect(新建)=片÷速度+T1+T2。
async fn dispatch_free(
    dsp: &mut DispatchState,
    cs: &CancelState,
    handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>],
    log: &LogFn,
) -> bool {
    // 回队：从在途摘掉、塞回队首（派发失败/无人接单共用）。
    fn requeue(dsp: &mut DispatchState, span: Span) {
        dsp.in_transit.retain(|s| *s != span);
        dsp.pending.push_front(span);
    }
    // 先弹后发：片在这一刻就从队首摘走——弹出即独占；队列里有片就派，不分起步片/切尾片/回队片：
    // 等"起步片领完"再开工的话，任何一个来源在领片前死掉，它的起步片就永远留在队首，整个派发器跟着瘫痪。
    let span = {
        if cs.cancel.load(Ordering::Relaxed) || cs.streaming.load(Ordering::Relaxed) {
            return false;
        }
        let Some(span) = dsp.pending.pop_front() else {
            return false;
        };
        // 问机器人回执的这几毫秒里它不在队列也不在名单上：对账时要算"有人负责"，免得被重复派。
        dsp.in_transit.push(span);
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
        if rep.dying || rep.cooling {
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
        if !dialing && total_chans < MAX_K {
            let ect = piece as f64 / src_speed + (rep.t1_ms + rep.t2_ms) as f64;
            if best.as_ref().map_or(true, |(e, _)| ect < *e) {
                best = Some((ect, Pick::New(i)));
            }
        }
    }
    let Some((_, pick)) = best else {
        // 没人能接：原样塞回队首，等下一轮。
        requeue(dsp, span);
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
        dsp.in_transit.retain(|s| *s != span);
        (log)(&logmsg);
        true
    } else {
        // 机器人已退出：片退回队首，等下一轮派给别人。
        requeue(dsp, span);
        false
    }
}

/// 加速器（只切一轮）：起跑 3 秒后做一次全局再平衡——观察所有忙碌通道，把剩余工作超过 2 秒的
/// 切到只剩 0.9 秒（按自身速率），切下的尾段按均分公式拆成尽量 ≤N 片（settings 的 accelThreads），
/// 批次按 ECT（含预留量模拟）重新派发，然后加速器退场，后续全靠普通派发器与对账兜底。
async fn accelerator(
    dsp: &mut DispatchState,
    handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>],
    log: &LogFn,
) {
    let reports = ask_robots(handles).await;

    // 观察：所有 speed_ready 来源的 Busy 通道，剩余 ECT > 2 秒的记入切尾计划。无其他门槛。
    struct CutPlan {
        robot: usize,
        chan: u64,
        start: u64,
        new_end: u64,
    }
    let mut plans: Vec<CutPlan> = Vec::new();
    for (i, rep) in reports.iter().enumerate() {
        let Some(rep) = rep else { continue };
        if rep.dying {
            continue;
        }
        if rep.speed <= 0.0 {
            continue;
        }
        for c in &rep.chans {
            if c.state != ChanState::Busy {
                continue;
            }
            let own = c.own_rate.unwrap_or(rep.speed);
            if own <= 0.0 {
                continue;
            }
            let Some(&(start, end)) = c.spans.first() else {
                continue;
            };
            let remain_ms = c.in_flight as f64 / own;
            if remain_ms <= CUT_OVER_MS {
                continue; // 剩余 ≤2 秒：不切
            }
            let new_end = cache::covered_run_end(start) + (KEEP_MS * own) as u64;
            if new_end >= end {
                continue; // 0.9 秒留量已覆盖全部剩余：无尾可切
            }
            if ((end - new_end) as f64) < CUT_MIN_MS * own {
                continue; // 切出量不足 1.1 秒：宁可不切（防细切）
            }
            plans.push(CutPlan {
                robot: i,
                chan: c.id,
                start,
                new_end,
            });
        }
    }
    if plans.is_empty() {
        return;
    }

    // 统一执行切尾，并行收确认回执：尾段起点按机器人侧实际已落盘位置校准（可能比计划短或为空）。
    let mut waits = Vec::with_capacity(plans.len());
    for p in &plans {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if handles[p.robot]
            .send(RobotMsg::CutTail {
                chan_id: p.chan,
                start: p.start,
                new_end: p.new_end,
                reply: tx,
            })
            .is_ok()
        {
            waits.push(rx);
        }
    }
    let mut tails: Vec<Span> = Vec::new();
    for rx in waits {
        let tail = tokio::time::timeout(Duration::from_millis(ASK_TIMEOUT_MS), rx)
            .await
            .ok()
            .and_then(|r| r.ok())
            .flatten();
        if let Some(t) = tail {
            tails.push(t);
        }
        // 回执超时的尾段不进重派——悬空部分由对账清扫兜底（10 秒定期），不重复派发。
    }
    if tails.is_empty() {
        return;
    }
    tails.sort_unstable();

    let reclaimed: u64 = tails.iter().map(|(s, e)| e - s).sum();
    dsp.last_cut_at = Some(Instant::now());

    // 拆片：按均分公式拆成尽量 ≤N 片（N = settings 的 accelThreads，片数上限而非硬指标）。
    let n_max = crate::settings::accel_threads().max(1) as usize;
    let pieces = split_spans_even(&tails, n_max);
    if pieces.is_empty() {
        return;
    }
    (log)(&format!(
        "[加速器] 切尾 {} 通道, 回收 {}B, 均分 {} 片重派",
        tails.len(),
        reclaimed,
        pieces.len()
    ));

    // 批次派发：一份快照逐片选目标，选中片的字节计入该目标的模拟在途——一批片不会按同一份旧状态全挤同一通道。
    let mut sim: HashMap<(usize, u64), u64> = HashMap::new();
    let mut sim_new: HashMap<usize, usize> = HashMap::new();
    let mut dispatched = 0usize;
    for &piece in &pieces {
        let len = piece.1 - piece.0;
        let mut best: Option<(f64, usize, DispatchTarget)> = None;
        let mut total_chans = 0usize;
        for (i, rep) in reports.iter().enumerate() {
            let Some(rep) = rep else { continue };
            if rep.dying || rep.cooling || rep.speed <= 0.0 {
                continue;
            }
            let dialing = rep.chans.iter().any(|c| c.state == ChanState::Dial);
            for c in &rep.chans {
                total_chans += 1;
                let sim_in = sim.get(&(i, c.id)).copied().unwrap_or(0);
                let in_flight = (c.in_flight + sim_in) as f64;
                match c.state {
                    ChanState::Dial => {}
                    ChanState::Idle => {
                        if !c.spans.is_empty() {
                            continue;
                        }
                        let ect = len as f64 / rep.speed + rep.t2_ms as f64;
                        if best.as_ref().map_or(true, |(e, _, _)| ect < *e) {
                            best = Some((ect, i, DispatchTarget::Channel(c.id)));
                        }
                    }
                    ChanState::Busy => {
                        if c.spans.len() != 1 {
                            continue;
                        }
                        let ect = (len as f64 + in_flight) / rep.speed + rep.t2_ms as f64;
                        if best.as_ref().map_or(true, |(e, _, _)| ect < *e) {
                            best = Some((ect, i, DispatchTarget::Channel(c.id)));
                        }
                    }
                }
            }
            let new_opened = sim_new.get(&i).copied().unwrap_or(0);
            if !dialing && total_chans + new_opened < MAX_K {
                let ect = len as f64 / rep.speed + (rep.t1_ms + rep.t2_ms) as f64;
                if best.as_ref().map_or(true, |(e, _, _)| ect < *e) {
                    best = Some((ect, i, DispatchTarget::NewChannel));
                }
            }
        }
        let Some((_, i, target)) = best else {
            dsp.pending.push_back(piece); // 没人能接：普通派发器下一拍接手
            continue;
        };
        match &target {
            DispatchTarget::Channel(id) => {
                *sim.entry((i, *id)).or_insert(0) += len;
            }
            DispatchTarget::NewChannel => {
                *sim_new.entry(i).or_insert(0) += 1;
            }
        }
        if handles[i]
            .send(RobotMsg::Dispatch(DispatchMsg {
                span: piece,
                target,
            }))
            .is_err()
        {
            dsp.pending.push_back(piece); // 机器人退出：片回队
        } else {
            dispatched += 1;
        }
    }
    if dispatched > 0 {
        (log)(&format!("[加速器] 重派 {dispatched} 片"));
    }
}

/// 把切下的尾段按最均匀拆分公式拆成尽量接近 n_max 片的连续子片：
/// q = S/n（整除），每片只能是 q 或 q+1；每个原区间按 L=⌈a/(q+1)⌉ 起步、补到 U=⌊a/q⌋，
/// 剩余份数按区间长度降序补；片数超限时保持实际可行份数（不为凑上限切碎区间）。
/// 片不跨原区间（字节连续性）；总尾段不足最小片长时自动减片数。
pub(crate) fn split_spans_even(tails: &[Span], n_max: usize) -> Vec<Span> {
    let total: u64 = tails.iter().map(|&(s, e)| e - s).sum();
    if total == 0 || n_max == 0 {
        return Vec::new();
    }
    // 最小片长约束：片数缩到总尾段够分为止（每片至少 p_min 字节）。
    let n = n_max.min(total as usize).max(1);
    let q = (total / n as u64) as i64;
    // 每个原区间的份数：L = ⌈a/(q+1)⌉ 起步（非空区间至少 1 片）。
    let mut t: Vec<usize> = tails
        .iter()
        .map(|&(s, e)| {
            let a = (e - s) as i64;
            (((a + q) / (q + 1)) as usize).max(1)
        })
        .collect();
    let sum: usize = t.iter().sum();
    if sum < n {
        // 剩余份数按区间长度降序补，补到各自的 U=⌊a/q⌋ 为止（补不满就保持，片数少于上限）。
        let mut order: Vec<usize> = (0..tails.len()).collect();
        order.sort_by_key(|&i| std::cmp::Reverse(tails[i].1 - tails[i].0));
        let mut rem = n - sum;
        for &i in &order {
            if rem == 0 {
                break;
            }
            let a = (tails[i].1 - tails[i].0) as i64;
            let u = (if q == 0 { a } else { a / q }) as usize;
            let add = rem.min(u.saturating_sub(t[i]));
            t[i] += add;
            rem -= add;
        }
    }
    // sum > n（碎片尾巴多）：保持 ΣL 片——每片仍 ≤q+1 均匀，不为凑上限切碎区间。
    let mut out = Vec::with_capacity(t.iter().sum::<usize>());
    for (&(s, e), &ti) in tails.iter().zip(t.iter()) {
        out.extend(cut_spans(s, e, ti as u64));
    }
    out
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

    // 清旧残留：新任务开始清掉上一任务的落盘状态，断点只认本次（探测数据不写盘，分片从 0 起）。
    cache::begin();

    let mut sources = collect_sources(url);
    if probe::has_token(url) {
        (log)("[下载器] 链接带 token, 只走直连");
    }
    let probe = Arc::new(Mutex::new(ProbeState::new()));
    // spawn 前先按来源数登记存活数，避免主循环首拍 worker 还没建连就误判全灭。
    let cs = Arc::new(CancelState::new(sources.len()));
    let bell = Arc::new(tokio::sync::Notify::new());
    let mut dsp = DispatchState::new();
    // 每个机器人一条电话线：run 本地持有发送口集合，交派发器/加速器/UI，不进表。
    let mut robot_txs: Vec<tokio::sync::mpsc::UnboundedSender<RobotMsg>> = Vec::new();
    let mut robot_rxs: Vec<tokio::sync::mpsc::UnboundedReceiver<RobotMsg>> = Vec::new();
    for _ in sources.iter() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        robot_txs.push(tx);
        robot_rxs.push(rx);
    }
    set_status(|s| {
        s.stage = "探测大小".to_string();
        s.channels = Vec::new();
    });
    // 全量上板：一开始所有来源都出现，标"建连中"——表示全量建线程；建连成功的由主循环逐拍更新明细，失败的由 AliveGuard 从面板移除。
    for (label, _) in sources.iter() {
        ui_upsert(label, label, 0, 0, 0, 0, "建连中");
    }

    let mut handles = Vec::new();
    for (si, (label, kind)) in sources.drain(..).enumerate() {
        let rx = robot_rxs.remove(0);
        let probe = probe.clone();
        let cs = cs.clone();
        let bell = bell.clone();
        let log = log.clone();
        let save_dir = path.to_string();
        let robot_tx = robot_txs[si].clone();
        handles.push(tokio::spawn(async move {
            // 探路片是主流程开局定的任务（不走派发器）：随来源线程显式下发，机器人转交第 0 条通道。
            worker::source_worker(
                label,
                kind,
                save_dir,
                rx,
                bell,
                cs,
                probe,
                robot_tx,
                log,
                (0, probe::PROBE_LEN),
            )
            .await;
        }));
    }
    // 声明在前、析构在后：先让 WorkerGuard 掐掉来源线程，再封存缓存、删临时文件夹。
    let _tmp = TmpGuard;
    let _guard = WorkerGuard(handles);

    // 主流程（含派发器）：事件驱动——片回队/来源状态变化敲钟即醒派片；200ms 一拍只管面板与收尾判定。
    let mut ticker = tokio::time::interval(Duration::from_millis(200));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_done = 0u64;
    let mut last_progress_at = Instant::now();
    let mut last_sweep = Instant::now();
    // 加速器：起跑计时 + 只切一轮的退场旗。
    let started_at = Instant::now();
    let mut accel_done = false;
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = bell.notified() => {}
        }
        if cancelled() {
            cs.cancel.store(true, Ordering::Relaxed);
            set_status(|s| {
                s.running = false;
                s.stage = "已取消".to_string();
            });
            return Ok(());
        }
        let streaming = cs.streaming.load(Ordering::Relaxed);
        if !streaming {
            // 切片：总长定案 + 胜者已产生（收到首字节）就切，不等探路片收满——探路片只是一片普通区间：
            // 赢家慢（收 512KB 要好几秒）别人干等，赢家中途死了更是全场卡死（实测）。探路片已在名单上，切完片各来源立刻开工，没收满的部分由对账补；
            // 同时关掉探路识别：此后不会再有区间被当成探路片。
            if !dsp.spans_ready {
                let fire = {
                    let p = probe.lock().unwrap_or_else(|e| e.into_inner());
                    p.total.is_some() && p.probe_won.is_some()
                };
                if fire {
                    let (total, head) = {
                        let p = probe.lock().unwrap_or_else(|e| e.into_inner());
                        (p.total.unwrap(), p.head_len)
                    };
                    let alive = cs.alive_workers.load(Ordering::Relaxed);
                    let spans = plan_spans_with_head(total, alive, head);
                    let n = spans.len();
                    dsp.spans_ready = true;
                    (log)(&format!(
                        "[下载器] 总 {total}B, {alive} 个存活来源按来源数均分 {n} 片, 每来源直领一片"
                    ));
                    // 每存活来源直领一片（NewChannel）：探测只管拿总长，速度各源开工实测——不走 ECT（此刻多数来源无速度可测）。
                    // 发失败/机器人已退的片回待派队列，由 ECT 派给活着的源；探路胜者同样开新通道（旧探路通道 Idle 后自然复用）。
                    for (i, tx) in robot_txs.iter().enumerate() {
                        if i >= spans.len() {
                            break; // 片少于来源（alive 计数偏差）：多余的来源等对账与后续片
                        }
                        if tx.send(RobotMsg::Dispatch(DispatchMsg {
                            span: spans[i],
                            target: DispatchTarget::NewChannel,
                        }))
                        .is_err()
                        {
                            dsp.pending.push_back(spans[i]);
                        }
                    }
                    for span in spans.iter().skip(robot_txs.len()) {
                        dsp.pending.push_back(*span);
                    }
                }
            }
            // 派发器（主流程）：待派队列里有片就问一圈机器人按 ECT 派给最快的通道，连续派到没得派为止——一片一片等下一拍（200ms）的话，几十片光派发就要好几秒。
            while dispatch_free(&mut dsp, &cs, &robot_txs, &log).await {}
        }
        let reports = ask_robots(&robot_txs).await;
        let (stream_done, stream_error, stream_written, alive, total) = {
            let p = probe.lock().unwrap_or_else(|e| e.into_inner());
            (
                p.stream_done,
                p.stream_error.clone(),
                p.stream_written,
                cs.alive_workers.load(Ordering::Relaxed),
                p.total.unwrap_or(0),
            )
        };
        let spans_ready = dsp.spans_ready;
        let done = TOTAL_DONE.load(Ordering::Relaxed);
        set_status(|s| {
            s.total = total;
            // done/percent 由 100ms 采样任务持续刷新（数据源同为 TOTAL_DONE），这里只管总量与阶段。
            s.stage = if streaming || total > 0 { "下载中" } else { "探测大小" }.to_string();
        });
        // 面板明细：拿到 report 的来源按稳定键更新（显示名用 report.label，通道逐条列已下/要下）；没 report 的（还在建连）保留初始"建连中"行，线程退出的由 AliveGuard 移除。
        // 已下架的来源会留在善后循环里继续回执，这里必须跳过，否则会把刚删掉的行又加回来。
        for rep in reports.iter().flatten() {
            if rep.dying {
                continue;
            }
            // 来源一行：负责总字节 = 名下所有通道 want 之和；速度机器人报 B/ms，面板按 B/s。
            let want: u64 = rep.chans.iter().map(|c| c.want).sum();
            let speed = (rep.speed * 1000.0) as u64;
            ui_upsert(&rep.panel_key, &rep.label, rep.done, want, rep.chans.len(), speed, "");
        }
        // 加速器（只切一轮）：起跑 3 秒后触发一次全局再平衡，之后退场。
        if !streaming && !accel_done && started_at.elapsed() >= ACCEL_TRIGGER {
            accel_done = true;
            accelerator(&mut dsp, &robot_txs, &log).await;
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
            // 对账：有通道退场/被切（退场计数变了）立刻对一次，另外每 SWEEP_EVERY 兜底对一次；只在待派队列空时做（队列里有片就先派），
            // 把"盘上没盖住、又没人负责"的区间切成片塞回队列。这是唯一的"回队"途径：通道退场/被切/来源下架都不交片，只要名单里没了、盘上又没盖住，这里就补。
            let orphan = cs.orphan_flag.swap(false, Ordering::Relaxed);
            let idle = dsp.pending.is_empty();
            if idle && (orphan || last_sweep.elapsed() >= SWEEP_EVERY) {
                last_sweep = Instant::now();
                let n = sweep_gaps(&mut dsp, &bell, &reports);
                if n > 0 {
                    (log)(&format!("[对账] {n} 片没人负责, 已塞回待派队列"));
                }
            }
        }
        if done > last_done {
            last_done = done;
            // 超时按真实时间判定，与唤醒次数无关——主循环有定时器/敲钟两种唤醒，事件密集时按轮数会提前误报。
            last_progress_at = Instant::now();
        }
        // 流式模式不算"全灭"：其他来源按设计退场，活口只剩胜者的流式通道，收尾只认 stream_done。
        if alive == 0 && !streaming {
            return Err(format!("所有来源退出, 进度停在 {done}/{total}B"));
        }
        if last_progress_at.elapsed() >= NO_PROGRESS_TIMEOUT {
            cs.cancel.store(true, Ordering::Relaxed);
            return Err(format!("长时间无进展（落盘停在 {done}B）"));
        }
    }

    // 收尾：必须已盖满；把临时文件放到目标位置。临时文件夹由 TmpGuard 在退出时整个删掉。
    let (total, name) = {
        let p = probe.lock().unwrap_or_else(|e| e.into_inner());
        (p.total.unwrap(), p.name.clone())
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

/// 取消标志：主循环巡检拍认领，置位即停并清缓存（流式循环只看任务表取消状态）。
static CANCEL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// 中途取消当前下载：置标志即返，主循环在下一拍收尾（清 .cache/tmp、状态置已取消）。
pub fn cancel() {
    CANCEL.store(true, Ordering::Relaxed);
}

fn cancelled() -> bool {
    CANCEL.swap(false, Ordering::Relaxed)
}

/// 启动一次下载（后台任务，不阻塞 webui）。`from_browser`：浏览器转交 = true。
pub fn start(url: String, path: String, log: LogFn, from_browser: bool) -> Result<(), String> {
    {
        let mut g = status_slot().lock().unwrap();
        if g.running {
            return Err("已有下载任务在跑".to_string());
        }
        *g = DownloadStatus {
            running: true,
            stage: "探测大小".to_string(),
            url: url.clone(),
            ..DownloadStatus::default()
        };
    }
    tokio::spawn(async move {
        let result = run(&url, &path, &log).await;
        match result {
            Ok(()) => {
                // 浏览器转交 + 开关开 + 真正下完（取消/失败不收）→ 收窗缩回托盘。
                let done = status_slot().lock().unwrap().stage == "完成";
                if from_browser
                    && done
                    && crate::settings::download_done_hide_window()
                {
                    crate::desktop::hide_via_proxy();
                }
            }
            Err(e) => {
                (log)(&format!("[下载器] {url} 失败: {e}"));
                set_status(|s| {
                    s.running = false;
                    s.stage = "失败".to_string();
                    s.error = e;
                });
            }
        }
    });
    Ok(())
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download_new.rs"]
mod tests_new;
