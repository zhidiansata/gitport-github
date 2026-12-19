//! 多来源分段编排：每个来源一个协调线程，拨号探路后把连接交给第 0 条常驻通道子任务；
//! 协调线程只经营本来源通道：收派发器指令（新建通道 / 转发给已有通道）、收通道子任务退出、
//! 失败时统一收回区间回队。派发器只算 ECT、从待派区间队列弹一个区间、往来源指令通道发通知。
//! 通道子任务只有「一条常驻 h1 连接 + 一个任务接收口」，片完待机复用；共享任务表传递 total 与速度档案。

use super::*;
use crate::robot::hands::Dialed;
use crate::server::upstream::{self};
use http_body_util::BodyExt;
use std::io::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// 探测等首帧预算（确认这个源真能吐数据，拿到即掐流丢弃）。
const PROBE_FRAME_BUDGET: Duration = Duration::from_secs(12);
/// 下载读单帧预算（服务端间歇给字节也算，别太激进）。
const FRAME_BUDGET: Duration = Duration::from_secs(30);
/// 传输期硬火警：跑起来后某一帧超过 2s 没到 = 通道坏了，报警下架整来源。
const FRAME_STALL: Duration = Duration::from_secs(2);
/// 等 total / 等片的轮询间隔。
const POLL: Duration = Duration::from_millis(80);
/// 派发器/加速器问机器人的回执超时（与主循环一拍对齐）。
const ASK_TIMEOUT_MS: u64 = 200;
/// 跟跳上限，防环。
const MAX_HOPS: u8 = 6;
/// 主循环无进展判失败的轮数（200ms × 300 = 60s）。
const NO_PROGRESS_ROUNDS: u32 = 300;
/// 爬坡预算：首帧未到的等待上限。3s 没首帧就判失败下架——和加速器 3s 启动对齐，
/// 让卡首帧的坏来源在加速器筛选前退干净。
const TTFB_BUDGET: Duration = Duration::from_secs(3);

/// 字节区间 (起点, 终点)；带着完整起止一路走，回队原样推回。
type Span = (u64, u64);

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChanState {
    /// 来源协调线程待拨（派发器选中新建）。
    Dial,
    /// 待机：连接健在，等任务。
    Idle,
    /// 在途：正在跑片。
    Busy,
}

/// 通道档案（机器人自攥；派发器/加速器只通过回执看快照）。
struct ChanStat {
    /// 全局通道号。
    id: u64,
    state: ChanState,
    /// 在途字节（当前片剩余，帧循环事件写）。
    in_flight: u64,
    /// 本通道手上的完整区间（当前在下的 + 排队待下），来源下架时原样回队。
    spans: Vec<Span>,
    /// 本通道累计下过的字节（面板显示用）。
    done: u64,
    /// 本通道这轮被分配到的总字节（面板显示用，派片时累加）。
    want: u64,
    /// 最近一片封板的时间轴；空闲也留着，被问速度时现算 robust_rate。
    /// 下一片开新轴替换，全局自增 id 区分。
    last_meter: Option<Arc<meter::Meter>>,
}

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
    /// 加速器切尾：把本机器人某通道当前片的终点缩到 new_end（尾段由加速器回队）。
    CutTail {
        chan_id: u64,
        start: u64,
        new_end: u64,
        ack: tokio::sync::oneshot::Sender<()>,
    },
    /// 加速器筛选：速度不在区间的来源自裁——片回队、通道 abort、线程退出。
    Retire(tokio::sync::oneshot::Sender<()>),
}

/// 单条通道的回执快照：只报通道自身状态，不带速度（速度是来源级，归机器人）。
#[derive(Clone)]
struct ChanReport {
    id: u64,
    state: ChanState,
    in_flight: u64,
    spans: Vec<Span>,
    /// 本通道累计下过 / 这轮分配到的字节（面板明细）。
    done: u64,
    want: u64,
}

/// 机器人回执：被问时现查现回，不读任何共享表里的来源状态。
#[derive(Clone)]
struct RobotReport {
    label: String,
    /// 面板稳定键（label0，直连不带 IP）——初始上板与后续更新用同一个键。
    panel_key: String,
    alive: bool,
    dying: bool,
    done: u64,
    t1_ms: u64,
    t2_ms: u64,
    /// 来源级速度 B/ms：起跑 3s 时从第一条通道时间轴现算一次记下，之后固定。
    speed: f64,
    /// 起跑 3s 到点对外说 ok——加速器据此判定该源已就绪。
    speed_ready: bool,
    chans: Vec<ChanReport>,
}

impl RobotReport {
    fn label(&self) -> &str {
        &self.label
    }
}

/// 机器人自己攥着的状态——表里一份不留，被问才给快照。
struct RobotState {
    label: String,
    /// 面板稳定键（label0，直连不带 IP）。
    panel_key: String,
    base_url: String,
    done: u64,
    alive: bool,
    dying: bool,
    t1_ms: u64,
    t2_ms: u64,
    /// 来源级速度 B/ms：起跑 3s 时从第一条通道时间轴算一次，之后固定不变。
    speed: f64,
    /// 起跑 3s 到点对外说 ok。
    speed_ready: bool,
    /// 起跑基准时刻（第一条通道开跑），用于计时 3s。
    run_at: Option<Instant>,
    chans: Vec<ChanStat>,
}

impl RobotState {
    /// 被问时现查快照：速度取来源级存好的值（不是每条通道各算各的）；
    /// 通道快照只报自身状态/在途，不带速度。
    fn report(&self) -> RobotReport {
        RobotReport {
            label: self.label.clone(),
            panel_key: self.panel_key.clone(),
            alive: self.alive,
            dying: self.dying,
            done: self.done,
            t1_ms: self.t1_ms,
            t2_ms: self.t2_ms,
            speed: self.speed,
            speed_ready: self.speed_ready,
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
                })
                .collect(),
        }
    }
}

/// 通道子任务退出结果。
enum ChanExit {
    DialFailed(String),
    DownloadFailed(String),
    Stopped,
}

static CHAN_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct TaskTable {
    /// 探大小任务是否已被领（互斥独占，一条记录一人领）。
    probe_claimed: bool,
    /// 探大小定案的总长（None = 没定案）。
    total: Option<u64>,
    /// 服务器给的文件名。
    name: Option<String>,
    /// 探路首包已写入 part(0) 的字节数（切初始区间时首片要盖住这段）。
    head_len: u64,
    /// 待派区间队列：调出即从队列消失，失败原样推回。
    pending: std::collections::VecDeque<Span>,
    /// 分片是否已就绪（建连全部结束 + total 定案后切一次）。
    spans_ready: bool,
    /// 建连成功的通道数。
    built_count: usize,
    /// 还在跑的来源任务数。
    alive_workers: usize,
    /// 加速器是否已触发（全程只一次）。
    accel_done: bool,
    /// 已切刀数（故障切尾不计；封顶 32−起步刀数）。
    accel_cuts: usize,
    /// 取消/收尾信号。
    cancel: bool,
    /// 警报钟：来源下架、片回队时敲响，主流程派发器醒来派片。
    /// Arc 化：锁内克隆出句柄再挂起等待，避免 std 锁守卫跨 await（!Send）。
    bell: Arc<tokio::sync::Notify>,
    /// 起步片领完 = true：表使命结束，后续片归派发器（结构上不可回到表时代）。
    dispatch_era: bool,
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
            probe_claimed: false,
            total: None,
            name: None,
            head_len: 0,
            pending: std::collections::VecDeque::new(),
            spans_ready: false,
            built_count: 0,
            alive_workers: 0,
            accel_done: false,
            accel_cuts: 0,
            cancel: false,
            bell: Arc::new(tokio::sync::Notify::new()),
            dispatch_era: false,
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

/// 来源下架收口：本机器人所有通道手上的区间原样取出、清空通道并标死；
/// 调用方把 returned 区间连同未处理通知推回表的待派队列。
fn retire_source(s: &mut RobotState) -> Vec<Span> {
    s.dying = true;
    s.chans.drain(..).flat_map(|c| c.spans).collect()
}

/// 按通道数平均分：n 个通道切 n 片，首尾相接、末片恰吃到 total；丢弃空区间。
#[cfg(test)]
fn plan_spans(total: u64, channels: usize) -> Vec<Span> {
    plan_spans_with_head(total, channels, 0)
}

/// 同均分，但首片必须盖住探路已落盘的 [0, head)：首片从 0 起，余下字节按通道数均分。
fn plan_spans_with_head(total: u64, channels: usize, head: u64) -> Vec<Span> {
    let head = head.min(total);
    if head == total {
        return if total == 0 {
            Vec::new()
        } else {
            vec![(0, total)]
        };
    }
    let n = channels.max(1);
    let chunk = (total - head).div_ceil(n as u64).max(1);
    let first_end = (head + chunk).min(total);
    let mut out = vec![(0, first_end)];
    let mut s = first_end;
    while s < total {
        let e = (s + chunk).min(total);
        out.push((s, e));
        s = e;
    }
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

/// 分段下载 h1 腿：表内走无SNI 串发（游标/候选照旧，3b0bef8 配方），表外走 SNI=host 现成 h1 拨号。
/// 返回 (裸 TLS 连接, 端点描述)；hyper http1 握手交给 h1_stream。
async fn dial_h1(host: &str, log: &LogFn) -> Result<(Dialed, String), String> {
    if crate::robot::route::dial_targets(host).is_some() {
        let (d, ip) = crate::robot::serial_dial_skip(
            crate::robot::DialSkip {
                host,
                tls_handshake: true,
                h1: true,
            },
            Some(log),
        )
        .await?;
        Ok((d, ip))
    } else {
        let tls = crate::robot::hands::dial_host_h1(host)
            .await
            .map_err(|e| e.to_string())?;
        Ok((Dialed::Tls(tls), host.to_string()))
    }
}

/// h1 单发已退役：常驻通道复用走 upstream::h1_send_on，新拨走 h1_connect + h1_send_on。

/// 探路结果：206 分段（total 必知）/ 200 流式（total=0 表示总长未知，保留响应体接着写）。
enum ProbeOutcome {
    Segmented {
        total: u64,
        name: Option<String>,
        head_len: u64,
    },
    Stream {
        body: upstream::BoxBody,
        head: bytes::Bytes,
        total: u64,
        name: Option<String>,
    },
}

/// 探大小：复用待机连接发 256KB Range（复用失败降级新拨），遇真 3xx 才重拨重跑。
/// 206 记总长+文件名并把首帧落进 part(0)；200 表示不支持 Range，保留响应体与首帧走流式。
async fn probe_size(
    conn: &mut Option<upstream::H1Sender>,
    url: &mut String,
    log: &LogFn,
) -> Result<ProbeOutcome, String> {
    for _ in 0..MAX_HOPS {
        // 首跳复用待机连接；连接失效只降级新拨一次，且新连接存回 conn 供后续复用。
        let resp = if let Some(s) = conn.as_mut() {
            let req = range_req(url, 0, super::probe::PROBE_LEN)
                .map_err(|e| format!("请求构造失败: {e}"))?;
            match upstream::h1_send_on(s, req, HEAD_BUDGET).await {
                Ok(pair) => pair,
                Err(_) => {
                    *conn = None;
                    let h = host_of(url);
                    let (dialed, _) = dial_h1(&h, log)
                        .await
                        .map_err(|e| format!("重拨 {h} 失败: {e}"))?;
                    let mut fresh = upstream::h1_connect(dialed).await?;
                    let req = range_req(url, 0, super::probe::PROBE_LEN)
                        .map_err(|e| format!("请求构造失败: {e}"))?;
                    let pair = upstream::h1_send_on(&mut fresh, req, HEAD_BUDGET).await?;
                    *conn = Some(fresh);
                    pair
                }
            }
        } else {
            let h = host_of(url);
            let (dialed, _) = dial_h1(&h, log)
                .await
                .map_err(|e| format!("重拨 {h} 失败: {e}"))?;
            let mut fresh = upstream::h1_connect(dialed).await?;
            let req = range_req(url, 0, super::probe::PROBE_LEN)
                .map_err(|e| format!("请求构造失败: {e}"))?;
            let pair = upstream::h1_send_on(&mut fresh, req, HEAD_BUDGET).await?;
            *conn = Some(fresh);
            pair
        };
        if resp.status().is_redirection() {
            let loc = resp
                .headers()
                .get(http::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
                .ok_or_else(|| format!("跳转 {} 无 Location", resp.status()))?;
            let new_url = resolve_location(url, &loc);
            let new_host = host_of(&new_url);
            (log)(&format!("[探路] 跳转 → {new_host}, 重拨重跑试探"));
            *conn = None; // 换 host：旧连接必弃
            *url = new_url;
            continue;
        }
        if !probe::usable(&resp) {
            return Err(format!("非文件响应 {}", resp.status()));
        }
        let kind = probe::classify_status(resp.status())?;
        let total = probe::total_of(&resp);
        let name = disposition_name(resp.headers());
        // 确认这条流真能吐首帧；分段首帧写 part(0) 不浪费，流式保留 body 继续写。
        let (frame, body) =
            probe::first_data_frame(resp.into_body(), Instant::now() + PROBE_FRAME_BUDGET).await;
        let head = match frame {
            probe::FirstFrame::Got(b) => b,
            probe::FirstFrame::FrameErr(e) => return Err(format!("探测首帧失败: {e}")),
            probe::FirstFrame::Ended => return Err("探测首帧前流已结束".to_string()),
            probe::FirstFrame::Timeout => return Err("探测首帧超时".to_string()),
        };
        match kind {
            probe::ProbeKind::Segmented => {
                if total == 0 {
                    return Err("总长为 0（缺 Content-Range/Content-Length）".to_string());
                }
                let head_len = head.len().min(total as usize);
                {
                    let (f, _) = cache::open_part_append(0)
                        .map_err(|e| format!("首包落盘失败: {e}"))?;
                    f.write_all(&head[..head_len])
                        .map_err(|e| format!("首包写盘失败: {e}"))?;
                    TOTAL_DONE.fetch_add(head_len as u64, Ordering::Relaxed);
                    (log)(&format!("[探路] 首包 {head_len}B 已落盘"));
                }
                // 探路响应体只读了首帧，连接不能安全复用；置空让第 0 条通道启动时显式新拨。
                *conn = None;
                return Ok(ProbeOutcome::Segmented {
                    total,
                    name,
                    head_len: head_len as u64,
                });
            }
            probe::ProbeKind::Stream => {
                return Ok(ProbeOutcome::Stream { body, head, total, name });
            }
        }
    }
    Err("跟跳次数超限".to_string())
}

/// 流式临时文件守卫：异常/取消/任务被 abort 时删除半成品，成功后解除武装。
/// 注意声明顺序要早于 File，确保 Windows 上先关文件再删。
struct TempCleanup {
    path: std::path::PathBuf,
    armed: bool,
}

impl Drop for TempCleanup {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// 200 单流写盘：首帧已到手，余下响应体逐帧写临时文件，写完改名；总长已知时校验长度。
/// 取消只看任务表状态（全局取消标志由主循环消费）；读帧按 FRAME_BUDGET 兜底不无限等。
async fn stream_to_file(
    mut body: upstream::BoxBody,
    head: bytes::Bytes,
    total: u64,
    name: Option<&str>,
    orig_url: &str,
    dir: &str,
    table: &Arc<Mutex<TaskTable>>,
    log: &LogFn,
) -> Result<u64, String> {
    let full = target_path_named_or_url(dir, orig_url, name)?;
    let fname = full
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_string();
    let tmp = full.with_file_name(format!(".{fname}.gitport-part"));
    let mut cleanup = TempCleanup {
        path: tmp.clone(),
        armed: true,
    };
    let mut file = std::fs::File::create(&tmp).map_err(|e| format!("建档失败: {e}"))?;
    let mut written = head.len() as u64;
    if table.lock().unwrap().cancel {
        return Err("取消".to_string());
    }
    file.write_all(&head)
        .map_err(|e| format!("写首片失败: {e}"))?;
    TOTAL_DONE.store(written, Ordering::Relaxed);
    loop {
        if table.lock().unwrap().cancel {
            return Err("取消".to_string());
        }
        let frame = match tokio::time::timeout(FRAME_BUDGET, body.frame()).await {
            Ok(Some(Ok(f))) => f,
            Ok(Some(Err(e))) => return Err(format!("流式读流失败: {e}")),
            Ok(None) => break,
            Err(_) => {
                return Err(format!("流式读帧超时 {}ms", FRAME_BUDGET.as_millis()));
            }
        };
        if let Ok(d) = frame.into_data() {
            if d.is_empty() {
                continue;
            }
            file.write_all(&d).map_err(|e| format!("写盘失败: {e}"))?;
            written += d.len() as u64;
            TOTAL_DONE.store(written, Ordering::Relaxed);
        }
    }
    if total > 0 && written != total {
        return Err(format!(
            "流式长度不符: 实收 {written}B != 服务器总长 {total}B"
        ));
    }
    file.flush().map_err(|e| format!("刷盘失败: {e}"))?;
    drop(file);
    std::fs::rename(&tmp, &full).map_err(|e| format!("改名失败: {e}"))?;
    cleanup.armed = false;
    (log)(&format!("[下载器] 完成: {} ({written}B)", full.display()));
    Ok(written)
}

/// 在来源的常驻通道上跑一片：已有连接直接复用；发送失败按片失败上报（来源下架），不隐式重拨；
/// 只有通道无连接或跟跳换 host 时才拨号，拨好的连接与跟跳新址写回通道供下一片复用。
/// 逐帧顺序写盘，meter 时间轴全程记录，片完回写 T2/速度档案。
/// 片的当前终点：加速器切尾后 robot 里该片终点被改小，下载循环每帧重读。
/// 找不到（通道已下架/片已回队）返回 None。
fn span_end(robot: &Arc<Mutex<RobotState>>, chan_id: u64, start: u64) -> Option<u64> {
    let s = robot.lock().unwrap_or_else(|e| e.into_inner());
    s.chans
        .iter()
        .find(|c| c.id == chan_id)?
        .spans
        .iter()
        .find(|(a, _)| *a == start)
        .map(|(_, e)| *e)
}

async fn download_span(
    conn: &mut Option<upstream::H1Sender>,
    url: &mut String,
    start: u64,
    end: u64,
    table: &Arc<Mutex<TaskTable>>,
    robot: &Arc<Mutex<RobotState>>,
    chan_id: u64,
    log: &LogFn,
) -> Result<(), String> {
    let (file, have) =
        cache::open_part_append(start).map_err(|e| format!("开分片失败: {e}"))?;
    let mut written = have;
    if start + written >= end {
        return Ok(());
    }
    let mut cur_url = url.to_string();
    let meter_label = robot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .label
        .clone();
    let (resp, meter) = 'ok: {
        let m;
        for _ in 0..MAX_HOPS {
            let cur = meter::open(); // 每条腿开表；跳转腿零采样即弃
            if conn.is_none() {
                let host = host_of(&cur_url);
                let (dialed, _) = dial_h1(&host, log)
                    .await
                    .map_err(|e| format!("建连失败: {e}"))?;
                *conn = Some(
                    upstream::h1_connect(dialed)
                        .await
                        .map_err(|e| format!("h1 握手失败: {e}"))?,
                );
            }
            let req = range_req(&cur_url, start + written, end)
                .map_err(|e| format!("请求构造失败: {e}"))?;
            let s = conn.as_mut().expect("上面已确保连接存在");
            let r = upstream::h1_send_on(s, req, HEAD_BUDGET)
                .await
                .map_err(|e| format!("取响应头失败: {e}"))?;
            if r.status().is_redirection() {
                let loc = r
                    .headers()
                    .get(http::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
                    .ok_or_else(|| "跳转无 Location".to_string())?;
                let new_url = resolve_location(&cur_url, &loc);
                (log)(&format!(
                    "[片路] 跳转 {} → {}",
                    host_of(&cur_url),
                    host_of(&new_url)
                ));
                cur_url = new_url;
                *url = cur_url.clone(); // 新址写回通道，下一片不再重复跟跳
                *conn = None; // 跳转响应体未读、连接不可复用：下一轮按新址新拨并保存
                continue;
            }
            m = Some(cur);
            break 'ok (r, m.expect("206 腿必已开表"));
        }
        return Err("跟跳次数超限".to_string());
    };
    if resp.status() != http::StatusCode::PARTIAL_CONTENT {
        return Err(format!("期望 206 实得 {}", resp.status()));
    }
    // 运行中就把轴存进机器人：3s 加速器要看第一批通道的速度，不能等片完封板才有值。
    // robust_rate 只读 samples，未封板也能现算；片完再存一次封板值覆盖。
    {
        let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = chan_mut(&mut s, chan_id) {
            c.last_meter = Some(meter.clone());
        }
    }
    let mut body = resp.into_body();
    loop {
        // 每帧重读片终点：加速器切尾缩段后这里立刻看到新终点；找不到=通道下架/片已回队。
        let Some(end_now) = span_end(robot, chan_id, start) else {
            return Err("通道已下架".to_string());
        };
        if table.lock().unwrap().cancel {
            return Err("取消".to_string());
        }
        if written >= end_now - start {
            break; // 写满当前（可能被切小过的）终点
        }
        // 硬阈值：首帧未到给 3s（TTFB_BUDGET），跑起来后某帧 2s 不到即判坏（FRAME_STALL）。
        let budget = if meter.has_samples() {
            FRAME_STALL
        } else {
            TTFB_BUDGET
        };
        let frame = tokio::time::timeout(budget, body.frame()).await;
        match frame {
            Ok(Some(Ok(f))) => {
                let d = match f.into_data() {
                    Ok(d) => d,
                    Err(_) => continue, // 尾帧：本片体尽
                };
                if d.is_empty() {
                    continue;
                }
                // 持 robot 锁重读当前终点再写盘：切尾消息可能在 await frame() 期间生效，
                // 用循环开头读的 end_now 会越过被切后的界、把字节写进已回队的区间。
                let n = {
                    let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                    if !chan_alive(&s, chan_id) {
                        return Err("通道已下架".to_string());
                    }
                    let cur_end = s
                        .chans
                        .iter()
                        .find(|c| c.id == chan_id)
                        .and_then(|c| c.spans.iter().find(|(a, _)| *a == start).map(|(_, e)| *e))
                        .unwrap_or(end_now);
                    let n = (d.len() as u64).min(cur_end.saturating_sub(start + written)) as usize;
                    if n == 0 {
                        continue; // 切尾后已写满新终点：丢弃这帧多余字节
                    }
                    file.write_all(&d[..n]).map_err(|e| format!("写盘失败: {e}"))?;
                    s.done += n as u64;
                    if let Some(c) = chan_mut(&mut s, chan_id) {
                        c.done += n as u64;
                        c.in_flight = cur_end.saturating_sub(start + written + n as u64);
                    }
                    n
                };
                meter.record(d.len() as u64); // 数据包到达：大小+时刻入轴
                written += n as u64;
                TOTAL_DONE.fetch_add(n as u64, Ordering::Relaxed);
            }
            Ok(Some(Err(e))) => return Err(format!("流错误: {e}")),
            Ok(None) => {
                let e_now = span_end(robot, chan_id, start).unwrap_or(end_now);
                if written >= e_now - start {
                    break;
                }
                return Err("流提前结束".to_string());
            }
            Err(_) => {
                // 火警：静默超预算 = 异常定案。片回队统一在调用方（单点，防二次回队抢别人的片）。
                let reason = format!("静默超预算 {}ms", budget.as_millis());
                meter.seal();
                (log)(&format!(
                    "[警报] 通道#{chan_id} 测速轴#{} {meter_label} {reason}",
                    meter.id
                ));
                return Err(reason);
            }
        }
    }
    // 区间读满即片完成：连接保持复用，错误路径已在上方直接返回。
    let _ = file.flush();
    meter.seal();
    // 把这条封板的时间轴留给机器人——空闲也留着，被问速度时现算 robust_rate。
    // T2 首帧爬坡写回本来源（加速器的 Ramp_fast 要用）；在途清零。速度不进表。
    {
        let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(first_ms) = meter.first_frame_ms() {
            s.t2_ms = first_ms;
        }
        if let Some(c) = chan_mut(&mut s, chan_id) {
            c.in_flight = 0;
            c.last_meter = Some(meter);
        }
    }
    Ok(())
}

enum PhaseA {
    Probe,
    Wait,
    Go,
}

/// 来源协调线程：拨号 → 抢探大小 → 206 后把连接交给第 0 条通道子任务，自己只管本来源通道：
/// 收派发器通知（新建通道 / 转发给已有通道）、收通道子任务退出结果、失败时统一收口回队。
async fn source_worker(
    _idx: usize,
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
        alive: false,
        dying: false,
        t1_ms: 0,
        t2_ms: 0,
        speed: 0.0,
        speed_ready: false,
        run_at: None,
        chans: Vec::new(),
    }));
    // 被问就现查现回——不读任何共享表里的来源状态。
    {
        let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
        r.base_url = kind.initial_url();
    }

    let original_url = kind.initial_url();
    let mut url = original_url.clone();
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
    // 建连连接升级为可复用 h1 句柄（探测与第 0 条通道共用）。
    let mut conn = match upstream::h1_connect(conn).await {
        Ok(s) => Some(s),
        Err(e) => {
            (log)(&format!("[建连] {label} ❌ {e}"));
            return;
        }
    };
    let my_chan_id;
    {
        let mut t = table.lock().unwrap();
        if t.streaming {
            return; // 别的来源已切流式：本线程自毁
        }
        let chan_id = CHAN_SEQ.fetch_add(1, Ordering::Relaxed);
        {
            let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
            r.label = label.clone();
            r.alive = true;
            r.t1_ms = t1_ms;
            r.chans.push(ChanStat {
                id: chan_id,
                state: ChanState::Idle,
                in_flight: 0,
                spans: Vec::new(),
                done: 0,
                want: 0,
                last_meter: None,
            });
        }
        t.built_count += 1; // 建连成功，登记为现成通道
        my_chan_id = chan_id;
    }

    // 阶段 A：查表抢探大小——领到就探（互斥独占），领不到就等 total 定案。
    loop {
        let act = {
            let t = table.lock().unwrap();
            if t.cancel || t.streaming {
                break;
            }
            if t.total.is_some() {
                PhaseA::Go
            } else if t.probe_claimed {
                PhaseA::Wait
            } else {
                PhaseA::Probe
            }
        };
        match act {
            PhaseA::Go => break,
            PhaseA::Wait => tokio::time::sleep(POLL).await,
            PhaseA::Probe => {
                // 二次确认：从判断到认领之间可能被别的任务抢走。
                let claimed = {
                    let mut t = table.lock().unwrap();
                    if t.streaming {
                        false
                    } else if !t.probe_claimed {
                        t.probe_claimed = true;
                        true
                    } else {
                        false
                    }
                };
                if !claimed {
                    if table.lock().unwrap().streaming {
                        return;
                    }
                    continue;
                }
                match probe_size(&mut conn, &mut url, &log).await {
                    Ok(ProbeOutcome::Segmented {
                        total,
                        name,
                        head_len,
                    }) => {
                        // 只记结果与文件名；分片由主循环在"建连全结束"后按通道数切。
                        let mut t = table.lock().unwrap();
                        t.total = Some(total);
                        t.name = name;
                        t.head_len = head_len;
                        (log)(&format!(
                            "[来源] {label} 探得 total={total}B (首包已落盘)"
                        ));
                        break;
                    }
                    Ok(ProbeOutcome::Stream {
                        body,
                        head,
                        total,
                        name,
                    }) => {
                        {
                            let mut t = table.lock().unwrap();
                            t.streaming = true;
                            if total > 0 {
                                t.total = Some(total);
                            }
                            t.name = name.clone();
                        }
                        (log)(&format!(
                            "[探路] {label} 不支持 Range (200), 切换流式单源下载 (总长 {})",
                            if total > 0 {
                                format!("{total}B")
                            } else {
                                "未知".to_string()
                            }
                        ));
                        let outcome = stream_to_file(
                            body,
                            head,
                            total,
                            name.as_deref(),
                            &original_url,
                            &save_dir,
                            &table,
                            &log,
                        )
                        .await;
                        if let Err(ref e) = outcome {
                            (log)(&format!("[来源] {label} 流式下载失败: {e}"));
                        }
                        let mut t = table.lock().unwrap();
                        match outcome {
                            Ok(n) => t.stream_written = n,
                            Err(e) => t.stream_error = Some(e),
                        }
                        t.stream_done = true;
                        t.bell.notify_waiters();
                        return;
                    }
                    Err(e) => {
                        (log)(&format!("[来源] {label} 探大小失败: {e}, 让位重试"));
                        // 销毁任务记录、放回表里让别人领——只留结果（total）的约定不变。
                        table.lock().unwrap().probe_claimed = false;
                        tokio::time::sleep(POLL).await;
                    }
                }
            }
        }
    }

    // 等分片就绪：建连全部结束 + total 定案，主循环按通道数切好进待派队列。
    loop {
        let ready = {
            let t = table.lock().unwrap();
            (t.spans_ready, t.cancel || t.streaming)
        };
        if ready.0 || ready.1 {
            break;
        }
        tokio::time::sleep(POLL).await;
    }
    {
        let t = table.lock().unwrap();
        if t.cancel || t.streaming {
            return; // 取消或已切流式：本线程自毁
        }
    }

    // 起步分布：从待派队列弹一个区间给第 0 条通道子任务；全部弹完即进入派发时代。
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
        if t.pending.is_empty() {
            t.dispatch_era = true;
        }
        r
    };

    // 本来源机器人持有全部通道子任务与其任务发送口。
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
    ));
    if let Some(span) = initial_span {
        if tx0.send(span).is_err() {
            let spans = {
                let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                chan_mut(&mut s, my_chan_id)
                    .map(|c| std::mem::take(&mut c.spans))
                    .unwrap_or_default()
            };
            let mut t = table.lock().unwrap();
            for r in spans {
                t.pending.push_back(r);
            }
            t.bell.notify_waiters();
        }
    }

    enum SrcEv {
        Msg(RobotMsg),
        Exit(Result<(u64, ChanExit), tokio::task::JoinError>),
        Tick,
    }
    loop {
        let ev = if js.is_empty() {
            tokio::select! {
                m = rx.recv() => match m { Some(m) => SrcEv::Msg(m), None => break },
                _ = tokio::time::sleep(Duration::from_millis(200)) => SrcEv::Tick,
            }
        } else {
            tokio::select! {
                m = rx.recv() => match m { Some(m) => SrcEv::Msg(m), None => break },
                r = js.join_next() => match r { Some(r) => SrcEv::Exit(r), None => SrcEv::Tick },
                _ = tokio::time::sleep(Duration::from_millis(200)) => SrcEv::Tick,
            }
        };
        match ev {
            SrcEv::Msg(RobotMsg::Probe(reply)) => {
                // 被问：现查自己的第一手状态回执，不读共享表。
                let report = robot.lock().unwrap_or_else(|e| e.into_inner()).report();
                let _ = reply.send(report);
            }
            SrcEv::Msg(RobotMsg::CutTail { chan_id, start, new_end, ack }) => {
                // 加速器切尾：只缩本机器人该片终点，下载循环每帧重读即见。
                {
                    let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(c) = chan_mut(&mut s, chan_id) {
                        if let Some(span) = c.spans.iter_mut().find(|(a, _)| *a == start) {
                            if new_end > start && new_end < span.1 {
                                span.1 = new_end;
                            }
                        }
                    }
                }
                let _ = ack.send(());
            }
            SrcEv::Msg(RobotMsg::Retire(ack)) => {
                // 加速器筛选淘汰：片原样回队、撤销本来源所有通道、线程退出（AliveGuard 减活）。
                let _ = ack.send(());
                let spans = retire_source(&mut robot.lock().unwrap_or_else(|e| e.into_inner()));
                {
                    let mut t = table.lock().unwrap();
                    for r in spans {
                        t.pending.push_back(r);
                    }
                    t.bell.notify_waiters();
                }
                (log)(&format!("[加速器] {label} 速度不达标, 来源退役, 片回队"));
                js.abort_all();
                return;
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
                            let cancel_streaming = {
                                let t = table.lock().unwrap();
                                t.cancel || t.streaming
                            };
                            let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                            if cancel_streaming
                                || s.dying
                                || s.chans.iter().any(|c| c.state == ChanState::Dial)
                            {
                                false
                            } else {
                                s.chans.push(ChanStat {
                                    id: new_id,
                                    state: ChanState::Dial,
                                    in_flight: m.span.1.saturating_sub(m.span.0),
                                    spans: vec![m.span],
                                    done: 0,
                                    want: m.span.1.saturating_sub(m.span.0),
                                    last_meter: None,
                                });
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
                                let cancel_streaming = {
                                    let t = table.lock().unwrap();
                                    t.cancel || t.streaming
                                };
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
                            t.bell.notify_waiters();
                        }
                    }
                }
                table.lock().unwrap().bell.notify_waiters();
            }
            SrcEv::Exit(Ok((chan_id, exit))) => match exit {
                ChanExit::DialFailed(reason) => {
                    channels.retain(|(id, _)| *id != chan_id);
                    let spans = {
                        let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                        let sp = chan_mut(&mut s, chan_id)
                            .map(|c| std::mem::take(&mut c.spans))
                            .unwrap_or_default();
                        s.chans.retain(|c| c.id != chan_id);
                        sp
                    };
                    let n = spans.len();
                    let mut t = table.lock().unwrap();
                    for r in spans {
                        t.pending.push_back(r);
                    }
                    t.bell.notify_waiters();
                    (log)(&format!(
                        "[扩容] 通道#{chan_id} {label} ❌ {reason}, 摘除通道, {n} 片回队"
                    ));
                }
                ChanExit::DownloadFailed(reason) => {
                    let mut extra = Vec::new();
                    while let Ok(msg) = rx.try_recv() {
                        if let RobotMsg::Dispatch(m) = msg {
                            extra.push(m.span);
                        }
                    }
                    let spans = retire_source(
                        &mut robot.lock().unwrap_or_else(|e| e.into_inner()),
                    );
                    let all: Vec<Span> = spans.into_iter().chain(extra).collect();
                    let n = all.len();
                    let mut t = table.lock().unwrap();
                    for r in all {
                        t.pending.push_back(r);
                    }
                    t.bell.notify_waiters();
                    (log)(&format!(
                        "[来源] {label} 通道#{chan_id} 片中断: {reason}, 来源下架, {n} 片回队"
                    ));
                    js.abort_all();
                    return;
                }
                ChanExit::Stopped => {
                    channels.retain(|(id, _)| *id != chan_id);
                    let cancel_streaming = {
                        let t = table.lock().unwrap();
                        t.cancel || t.streaming
                    };
                    let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                    if !cancel_streaming && !s.dying {
                        let spans = chan_mut(&mut s, chan_id)
                            .map(|c| std::mem::take(&mut c.spans))
                            .unwrap_or_default();
                        s.chans.retain(|c| c.id != chan_id);
                        if !spans.is_empty() {
                            drop(s);
                            let mut t = table.lock().unwrap();
                            for r in spans {
                                t.pending.push_back(r);
                            }
                            t.bell.notify_waiters();
                        }
                    }
                }
            },
            SrcEv::Exit(Err(e)) => {
                let mut extra = Vec::new();
                while let Ok(msg) = rx.try_recv() {
                    if let RobotMsg::Dispatch(m) = msg {
                        extra.push(m.span);
                    }
                }
                let spans = retire_source(
                    &mut robot.lock().unwrap_or_else(|e| e.into_inner()),
                );
                let all: Vec<Span> = spans.into_iter().chain(extra).collect();
                let n = all.len();
                let mut t = table.lock().unwrap();
                for r in all {
                    t.pending.push_back(r);
                }
                t.bell.notify_waiters();
                (log)(&format!(
                    "[来源] {label} 通道任务异常: {e}, 来源下架, {n} 片回队"
                ));
                js.abort_all();
                return;
            }
            SrcEv::Tick => {
                let cancel_streaming = {
                    let t = table.lock().unwrap();
                    t.cancel || t.streaming
                };
                let now = Instant::now();
                let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                if cancel_streaming || s.dying {
                    break;
                }
                // 起跑 3s 到点：从第一条通道时间轴现算一次来源级速度，记下并对外说 ok。
                // 只算一次；没样本（首片还没吐字节）就记 0，但照样说 ok，交给 TTFB 下架。
                if !s.speed_ready {
                    let due = s
                        .run_at
                        .map(|at| now.duration_since(at) >= Duration::from_secs(3))
                        .unwrap_or(false);
                    if due {
                        let speed = s
                            .chans
                            .first()
                            .and_then(|c| c.last_meter.as_ref())
                            .map(|m| m.robust_rate().0)
                            .unwrap_or(0.0);
                        s.speed = speed;
                        s.speed_ready = true;
                        drop(s);
                        (log)(&format!("[就绪] {label} 起跑3s ok, 来源速度 {speed:.3} B/ms"));
                    }
                }
            }
        }
    }
    js.abort_all();
}

/// 通道子任务：一条常驻 h1 连接 + 一个任务接收口；从接收口收区间下载，
/// 片完置待机等下一片，消息通道自然排队；失败把结果交回来源协调线程。
async fn channel_task(
    chan_id: u64,
    initial_conn: Option<upstream::H1Sender>,
    base_url: String,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Span>,
    table: Arc<Mutex<TaskTable>>,
    robot: Arc<Mutex<RobotState>>,
    label: String,
    log: LogFn,
) -> (u64, ChanExit) {
    let mut conn = match initial_conn {
        Some(s) => Some(s),
        None => {
            let t1 = Instant::now();
            let (dialed, endpoint) = match dial_h1(&host_of(&base_url), &log).await {
                Ok(x) => x,
                Err(e) => return (chan_id, ChanExit::DialFailed(format!("建连失败: {e}"))),
            };
            let alive = {
                let cancel_streaming = {
                    let t = table.lock().unwrap();
                    t.cancel || t.streaming
                };
                let s = robot.lock().unwrap_or_else(|e| e.into_inner());
                !cancel_streaming && chan_alive(&s, chan_id)
            };
            if !alive {
                return (chan_id, ChanExit::Stopped);
            }
            let s = match upstream::h1_connect(dialed).await {
                Ok(s) => s,
                Err(e) => return (chan_id, ChanExit::DialFailed(format!("h1 握手失败: {e}"))),
            };
            let t1_ms = t1.elapsed().as_millis() as u64;
            {
                let cancel_streaming = {
                    let t = table.lock().unwrap();
                    t.cancel || t.streaming
                };
                let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
                if cancel_streaming || !chan_alive(&r, chan_id) {
                    return (chan_id, ChanExit::Stopped);
                }
                r.t1_ms = t1_ms;
                if let Some(c) = chan_mut(&mut r, chan_id) {
                    c.state = ChanState::Idle;
                }
            }
            (log)(&format!("[通道] 通道#{chan_id} {label} ✅h1 {endpoint}"));
            Some(s)
        }
    };
    let mut url = base_url;
    loop {
        let span = match rx.recv().await {
            Some(s) => s,
            None => return (chan_id, ChanExit::Stopped),
        };
        let (start, end) = span;
        {
            let cancel_streaming = {
                let t = table.lock().unwrap();
                t.cancel || t.streaming
            };
            let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
            if cancel_streaming || !chan_alive(&r, chan_id) {
                return (chan_id, ChanExit::Stopped);
            }
            if let Some(c) = chan_mut(&mut r, chan_id) {
                c.state = ChanState::Busy;
                c.in_flight = end.saturating_sub(start);
            }
            // 来源起跑基准：第一条通道开跑那一刻记下，来源线程据此计时 3s 记速度并说 ok。
            if r.run_at.is_none() {
                r.run_at = Some(Instant::now());
            }
        }
        match download_span(&mut conn, &mut url, start, end, &table, &robot, chan_id, &log).await {
            Ok(()) => {
                let still = {
                    let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
                    match chan_mut(&mut r, chan_id) {
                        None => false,
                        Some(c) => {
                            c.spans.retain(|s| *s != span);
                            c.state = ChanState::Idle;
                            c.in_flight = 0;
                            true
                        }
                    }
                };
                if !still {
                    return (chan_id, ChanExit::Stopped);
                }
                (log)(&format!(
                    "[来源] {label} 通道#{chan_id} 片完成 [{start}, {end})"
                ));
                table.lock().unwrap().bell.notify_waiters();
            }
            Err(e) => return (chan_id, ChanExit::DownloadFailed(e)),
        }
    }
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

/// 派发器：问一圈机器人拿第一手速度/在途，按三式 ECT 取最小派片。
/// ect(空闲)=片÷速度+T2；ect(忙碌)=(片+在途)÷速度+T2；ect(新建)=片÷速度+T1+T2。
async fn dispatch_free(
    table: &Arc<Mutex<TaskTable>>,
    handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>],
    log: &LogFn,
) {
    let (span, ready) = {
        let t = table.lock().unwrap();
        (t.pending.front().copied(), t.dispatch_era && !t.cancel && !t.streaming)
    };
    if !ready {
        return;
    }
    let Some(span) = span else {
        return;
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
        if !rep.alive || rep.dying {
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
        if !dialing && total_chans < MAX_K {
            let ect = piece as f64 / src_speed + (rep.t1_ms + rep.t2_ms) as f64;
            if best.as_ref().map_or(true, |(e, _)| ect < *e) {
                best = Some((ect, Pick::New(i)));
            }
        }
    }
    let Some((_, pick)) = best else {
        return;
    };
    let (target, logmsg) = match pick {
        Pick::Chan(i, chan_id) => {
            let label = reports[i].as_ref().map(|r| r.label()).unwrap_or_default();
            (
                DispatchTarget::Channel(chan_id),
                format!("[派发] 片 [{}, {}) → {} 通道#{}", span.0, span.1, label, chan_id),
            )
        }
        Pick::New(i) => {
            let label = reports[i].as_ref().map(|r| r.label()).unwrap_or_default();
            (
                DispatchTarget::NewChannel,
                format!("[扩容] 片 [{}, {}) 新建通道 → {}", span.0, span.1, label),
            )
        }
    };
    let i = match pick {
        Pick::Chan(i, _) => i,
        Pick::New(i) => i,
    };
    if handles[i].send(RobotMsg::Dispatch(DispatchMsg { span, target })).is_ok() {
        let mut t = table.lock().unwrap();
        // 只对仍等同于队首的这片 pop，避免竞态下弹走别人的片。
        if t.pending.front() == Some(&span) {
            t.pending.pop_front();
        }
        (log)(&logmsg);
    }
}

/// 把 m 个切段（每段 [start,end)，大小 a_i）按公式均匀切成 X 片，每片 q 或 q+1。
/// 正常：L=ceil(a/(q+1)), U=floor(a/q)，ΣL≤X≤ΣU 时先给每段 L 片、再补到 U。
/// 不可行（有段太小凑不出一片）：按段长比例分配、总和凑够 X，段内均分、最后一片吸收尾差。
/// 返回 (片区间, 用的 q)；保证所有片首尾落在原段内、总和守恒。
fn split_cuts_into(seg: &[Span], x: usize) -> Vec<Span> {
    if seg.is_empty() || x == 0 {
        return Vec::new();
    }
    let sizes: Vec<u64> = seg.iter().map(|(s, e)| e.saturating_sub(*s)).collect();
    let total: u64 = sizes.iter().sum();
    if total == 0 {
        return Vec::new();
    }
    let x = x.min(total as usize); // 每片至少 1 字节，片数不超过总字节
    let q = total / x as u64;
    let r = (total % x as u64) as usize; // r 片是 q+1，其余 q

    // 每段分到的片数 t_i。
    let t: Vec<usize> = if q > 0 {
        let lo: Vec<usize> = sizes
            .iter()
            .map(|&a| ((a + q) / (q + 1)) as usize) // ceil(a/(q+1))
            .collect();
        let hi: Vec<usize> = sizes.iter().map(|&a| (a / q) as usize).collect();
        let sum_lo: usize = lo.iter().sum();
        let sum_hi: usize = hi.iter().sum();
        if sum_lo <= x && x <= sum_hi {
            let mut t = lo;
            let mut left = x - sum_lo;
            // 从段大的优先补到 hi
            let mut order: Vec<usize> = (0..seg.len()).collect();
            order.sort_by_key(|&i| std::cmp::Reverse(sizes[i]));
            for i in order {
                if left == 0 {
                    break;
                }
                let add = (hi[i] - t[i]).min(left);
                t[i] += add;
                left -= add;
            }
            t
        } else {
            // 降级：按段长比例分配，再增减凑够 X
            let mut t: Vec<usize> = sizes
                .iter()
                .map(|&a| ((a as f64 / total as f64) * x as f64).round() as usize)
                .collect();
            let mut sum: usize = t.iter().sum();
            // 多退少补：从最大段开始加/减
            let mut order: Vec<usize> = (0..seg.len()).collect();
            order.sort_by_key(|&i| std::cmp::Reverse(sizes[i]));
            while sum < x {
                for &i in &order {
                    if sum >= x {
                        break;
                    }
                    t[i] += 1;
                    sum += 1;
                }
            }
            while sum > x {
                for &i in &order {
                    if sum <= x {
                        break;
                    }
                    if t[i] > 0 {
                        t[i] -= 1;
                        sum -= 1;
                    }
                }
            }
            t
        }
    } else {
        // q==0（S<X，每片至少 1 字节）：只切 total 片，每片 1 字节
        vec![1; seg.len()]
    };
    // 每段切成 t_i 片：尽量 q+1，余下 q；最后一片吸收尾差。
    let mut out = Vec::with_capacity(x);
    for (i, &(s, e)) in seg.iter().enumerate() {
        let cnt = t[i];
        if cnt == 0 {
            continue;
        }
        let a = sizes[i];
        // 该段里 (q+1) 大片的个数：a - q*cnt（其余是 q）；钳到 [0,cnt]。
        let big = ((a as i64 - q as i64 * cnt as i64).max(0).min(cnt as i64)) as usize;
        let mut pos = s;
        for k in 0..cnt {
            let len = if k < big { q + 1 } else { q };
            let end = if k + 1 == cnt { e } else { pos + len }; // 末片吃到段尾，吸收尾差
            if end > pos {
                out.push((pos, end));
            }
            pos = end;
        }
    }
    let _ = r; // r 仅用于推导 q 的均匀性；实际 by big 分配
    out
}

/// 加速器：起跑就位 3s 后触发一次。
/// 第一步按速度筛来源：全场有速度来源取最快通道速度，V_fast 为全场最大，
/// 速度不在 [0.6·V_fast, V_fast] 的来源自裁（片回队、线程退出）。速度=0 的归 TTFB 下架，不进筛选。
/// 第二步：每个 Busy 通道 ECT>2s 才切，按降到 1.5s 算切量（留 1.5×速度、切 在途−留），
/// 每通道只切一刀；收集所有切段用公式均分成 32−n 片，一次回队。
async fn accelerate(
    table: &Arc<Mutex<TaskTable>>,
    handles: &[tokio::sync::mpsc::UnboundedSender<RobotMsg>],
    log: &LogFn,
) {
    let reports = ask_robots(handles).await;

    // 速度是来源级（起跑3s记下），直接取机器人报上来的 speed；速度=0 的不进筛选。
    let mut src_speed: Vec<f64> = vec![0.0; reports.len()];
    for (i, rep) in reports.iter().enumerate() {
        let Some(rep) = rep else { continue };
        if !rep.alive || rep.dying {
            continue;
        }
        src_speed[i] = rep.speed;
    }
    let v_fast = src_speed.iter().copied().fold(0.0f64, f64::max);
    if v_fast <= 0.0 {
        return;
    }

    // 第一步：速度不达标（< 0.6·V_fast，且 >0 已在上面筛掉 0）的来源自裁。
    let floor = 0.6 * v_fast;
    let mut retired = 0usize;
    for (i, &s) in src_speed.iter().enumerate() {
        if s == 0.0 || s >= floor {
            continue; // 没速度的交给 TTFB；达标或不低于下界的留下
        }
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if handles[i]
            .send(RobotMsg::Retire(reply_tx))
            .is_err()
            || tokio::time::timeout(Duration::from_millis(ASK_TIMEOUT_MS), reply_rx)
                .await
                .is_err()
        {
            continue;
        }
        retired += 1;
    }

    // 第二步：留下的来源（速度达标或全场最快）里，汇集忙碌且有速度的通道。
    let mut holders: Vec<(usize, ChanReport)> = Vec::new();
    for (i, rep) in reports.iter().enumerate() {
        if src_speed[i] == 0.0 || src_speed[i] < floor {
            continue; // 被淘汰/没速度的来源，其通道不参与切
        }
        let Some(rep) = rep else { continue };
        if !rep.alive || rep.dying {
            continue;
        }
        for c in &rep.chans {
            if c.state == ChanState::Busy {
                holders.push((i, c.clone()));
            }
        }
    }
    if holders.is_empty() {
        if retired > 0 {
            (log)(&format!("[加速器] 3s 到点, 淘汰 {retired} 个慢来源, 无通道可切"));
        }
        return;
    }

    // 每个 Busy 通道：ECT>2s 才切，按降到 1.5s 算切量；每通道只切一刀。
    // 收集切段 (来源idx, 通道, 原区间, 切量)。
    let keep_ms = 1500.0f64; // 留 1.5s 的活
    let cut_over_ms = 2000.0f64; // ECT 超过 2s 才切
    let mut cuts_raw: Vec<(usize, ChanReport, Span, u64)> = Vec::new();
    for (src_i, c) in &holders {
        let src_speed_i = src_speed[*src_i];
        let ect_ms = c.in_flight as f64 / src_speed_i;
        if ect_ms <= cut_over_ms {
            continue;
        }
        let Some(&(start, end)) = c.spans.first() else { continue };
        let remaining = c.in_flight.min(end.saturating_sub(start));
        // 留 = 1.5×速度（B/ms × ms = B）；切 = 在途 − 留。
        let keep = (keep_ms * src_speed_i) as u64;
        let cut = remaining.saturating_sub(keep).min(remaining.saturating_sub(1));
        if cut == 0 {
            continue;
        }
        cuts_raw.push((*src_i, c.clone(), (start, end), cut));
    }
    if cuts_raw.is_empty() {
        if retired > 0 {
            (log)(&format!("[加速器] 3s 到点, 淘汰 {retired} 慢来源, 无通道超 2s 可切"));
        }
        return;
    }

    // 一刀一个：改机器人片终点（切尾缩段），留 ack 确认；收集切下来的段。
    let mut cut_segments: Vec<Span> = Vec::new(); // [new_end, end)
    let mut done_cuts: Vec<(usize, ChanReport, u64)> = Vec::new();
    for (src_i, c, (start, end), cut) in &cuts_raw {
        let new_end = end - cut;
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if handles[*src_i]
            .send(RobotMsg::CutTail {
                chan_id: c.id,
                start: *start,
                new_end,
                ack: reply_tx,
            })
            .is_err()
            || tokio::time::timeout(Duration::from_millis(ASK_TIMEOUT_MS), reply_rx)
                .await
                .is_err()
        {
            continue;
        }
        cut_segments.push((new_end, *end));
        done_cuts.push((*src_i, c.clone(), *cut));
    }
    if cut_segments.is_empty() {
        return;
    }

    // 收集到的切段按公式均分成 32−n 片。
    let built = table.lock().unwrap().built_count;
    let x = 32usize.saturating_sub(built).max(1);
    let pieces = split_cuts_into(&cut_segments, x);
    let cuts = done_cuts.len();

    // 尾片一次回队、一次敲钟；刀数累加。
    {
        let mut t = table.lock().unwrap();
        for s in pieces {
            t.pending.push_back(s);
        }
        t.accel_cuts += cuts;
        t.bell.notify_waiters();
    }
    (log)(&format!(
        "[加速器] 3s 到点, 淘汰 {retired} 慢来源, {cuts} 通道超 2s 切到 1.5s, 均分 {} 片 (累计 {}/{})",
        x,
        table.lock().unwrap().accel_cuts,
        32usize.saturating_sub(built)
    ));
}

/// 新的分段编排入口。
pub(crate) async fn run(url: &str, path: &str, log: &LogFn) -> Result<(), String> {
    TOTAL_DONE.store(0, Ordering::Relaxed);
    let _ui = spawn_speed_sampler(|speed, now| {
        set_status(|s| {
            s.speed = speed;
            s.done = now;
            if s.total > 0 {
                s.percent = now as f64 / s.total as f64 * 100.0;
            }
        });
    });

    // 清旧残留：断点只认本次（探测数据不写盘，分片从 0 起）。
    cache::reset()?;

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
    for (idx, ((label, kind), rx)) in sources
        .into_iter()
        .zip(robot_rxs.into_iter())
        .enumerate()
    {
        let t = table.clone();
        let log = log.clone();
        let save_dir = path.to_string();
        handles.push(tokio::spawn(async move {
            source_worker(idx, label, kind, save_dir, rx, t, log).await;
        }));
    }
    let _guard = WorkerGuard(handles);

    // 主流程（含派发器）：事件驱动——片回队/来源状态变化敲钟即醒派片；200ms 一拍只管面板与收尾判定。
    let mut ticker = tokio::time::interval(Duration::from_millis(200));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_done = 0u64;
    let mut no_progress = 0u32;
    loop {
        let bell = table.lock().unwrap().bell.clone();
        tokio::select! {
            _ = ticker.tick() => {}
            _ = bell.notified() => {}
        }
        if cancelled() {
            table.lock().unwrap().cancel = true;
            let _ = std::fs::remove_dir_all(cache::cache_dir());
            set_status(|s| {
                s.running = false;
                s.stage = "已取消".to_string();
            });
            return Ok(());
        }
        let streaming = table.lock().unwrap().streaming;
        if !streaming {
            // total 定案 + 所有能建连的通道都建完 → 按现成通道数平均分，切一次。
            {
                let mut t = table.lock().unwrap();
                if !t.streaming
                    && !t.spans_ready
                    && t.total.is_some()
                    && t.built_count > 0
                    && t.built_count == t.alive_workers
                {
                    let total = t.total.unwrap();
                    let spans = plan_spans_with_head(total, t.built_count, t.head_len);
                    let n = spans.len();
                    t.pending = spans.into();
                    t.spans_ready = true;
                    (log)(&format!(
                        "[下载器] 总 {total}B, {} 个通道按通道数均分 {} 片",
                        t.built_count, n
                    ));
                }
            }
            // 派发器（主流程）：表时代结束（起步片领完）后，问一圈机器人按 ECT 派片。
            dispatch_free(&table, &robot_txs, &log).await;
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
            s.done = done;
            if total > 0 {
                s.percent = done as f64 / total as f64 * 100.0;
            }
            s.stage = if streaming || total > 0 { "下载中" } else { "探测大小" }.to_string();
        });
        // 面板明细：拿到 report 的来源按稳定键更新（显示名用 report.label，通道逐条列已下/要下）。
        // 没 report 的（还在建连）保留初始"建连中"行；线程退出的由 AliveGuard 移除。
        for rep in reports.iter().flatten() {
            if !rep.alive {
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
        // 加速器：加速器不自己计时——收齐在场所有来源线程的起跑3s ok 才正式启动一次。
        // 在场 = 还活着、有回执的来源；已下架/没回执的不算，不卡住触发器。
        if !streaming {
            let fire = {
                let t = table.lock().unwrap();
                if t.accel_done {
                    false
                } else {
                    let present: Vec<&RobotReport> = reports
                        .iter()
                        .flatten()
                        .filter(|r| r.alive && !r.dying)
                        .collect();
                    !present.is_empty() && present.iter().all(|r| r.speed_ready)
                }
            };
            if fire {
                table.lock().unwrap().accel_done = true;
                accelerate(&table, &robot_txs, &log).await;
            }
        }
        if streaming {
            if stream_done {
                let _ = std::fs::remove_dir_all(cache::cache_dir());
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
        } else if spans_ready && total > 0 && done >= total {
            // TOTAL_DONE 是实际落盘字节，达到 total 即文件完整，直接收尾合并。
            // 不再附加 spans_settled：加速器切尾/回队的记账残留不该挡住已完成的文件。
            break;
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

    // 收尾：合并前自检首尾相接 + 总长吻合，不写半个坏文件。
    let (total, name) = {
        let t = table.lock().unwrap();
        (t.total.unwrap(), t.name.clone())
    };
    let full_path = target_path_named_or_url(path, url, name.as_deref())?;
    let written = cache::merge(&full_path, total)?;
    let _ = std::fs::remove_dir_all(cache::cache_dir());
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
