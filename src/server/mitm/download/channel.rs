//! 通道子任务：一条常驻 h1 连接 + 一个任务接收口，收区间逐帧写盘；跟跳、切尾识别、测速轴都在这一侧。
//! 状态分工：通道只做传感器/搬运工/协议执行者——记账（拨号/领片/帧到货/片完）经消息发机器人（RobotMsg），
//! 探路结论（总长/文件名/流式收场）直写 ProbeState（探路通道是它的唯一写者），取消/流式看 CancelState 原子，
//! 存活看自己的 alive 旗。编排侧件（RobotState/ChanCtx）在 worker.rs，主流程在 mod.rs。

use super::*;
use crate::server::mitm::download::worker::ChanCtx;
use crate::server::upstream::{self};
use http_body_util::BodyExt;
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// 测速轴号发号器（原 meter.rs）。
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// 探测等首帧预算（确认这个源真能吐数据，拿到即掐流丢弃）。
const PROBE_FRAME_BUDGET: Duration = Duration::from_secs(12);
/// 下载读单帧预算（服务端间歇给字节也算，别太激进）。
const FRAME_BUDGET: Duration = Duration::from_secs(30);
/// 传输期硬火警：跑起来后某一帧超过 2s 没到 = 通道坏了，报警下架整来源。
const FRAME_STALL: Duration = Duration::from_secs(2);

/// 跟跳上限，防环。
const MAX_HOPS: u8 = 6;

/// 爬坡预算：首帧未到的等待上限。3s 没首帧就判失败下架——和加速器 3s 启动对齐，让卡首帧的坏来源在加速器筛选前退干净。
const TTFB_BUDGET: Duration = Duration::from_secs(3);

/// 探路响应头预算：codeload 这类源对大仓要在服务器端现打包才吐首字节（实测 terminal 主干 >8s），探路单独放宽；普通分段的 HEAD_BUDGET 不动。
const PROBE_HEAD_BUDGET: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChanState {
    /// 来源协调线程待拨（派发器选中新建）。
    Dial,
    /// 待机：连接健在，等任务。
    Idle,
    /// 在途：正在跑片。
    Busy,
}

/// 通道档案（机器人自攥；派发器/加速器只通过回执看快照）。
pub(crate) struct ChanStat {
    /// 全局通道号。
    pub(crate) id: u64,
    pub(crate) state: ChanState,
    /// 在途字节（当前片剩余，帧循环事件写）。
    pub(crate) in_flight: u64,
    /// 本通道手上的完整区间（当前在下的 + 排队待下）："谁负责哪"的名单，对账时据此区分"有人负责"和"没人管"。
    pub(crate) spans: Vec<Span>,
    /// 本通道累计下过的字节（面板显示用）。
    pub(crate) done: u64,
    /// 本通道这轮被分配到的总字节（面板显示用，派片时累加）。
    pub(crate) want: u64,
    /// 本片首个数据字节到达时刻 / 本片已写字节数：算这条通道自己在这一片上的实际速率；来源级速度会被同源的快通道带高，看不出一条在龟速爬的连接（实测收尾时一片攥在龟速连接手里 10 秒）。
    pub(crate) piece_at: Option<Instant>,
    pub(crate) piece_bytes: u64,
    /// 通道自持终点原子（账上只登记引用）：通道领片写原始终点，切尾命令由机器人直发改小；下载循环每帧读它，零锁、命令立即生效。
    pub(crate) cur_end: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// 存活旗（机器人造，摘除时清零）：通道帧循环每帧读它，旗倒即自毁——替代旧的共享档案查询。
    pub(crate) alive: Arc<AtomicBool>,
}

impl ChanStat {
    /// 新通道登记：记账字段（done/cur_end/piece_at/piece_bytes）全零起步，存活旗立起。
    pub(crate) fn new(id: u64, state: ChanState, in_flight: u64, spans: Vec<Span>, want: u64) -> Self {
        Self {
            id,
            state,
            in_flight,
            spans,
            done: 0,
            want,
            cur_end: None,
            piece_at: None,
            piece_bytes: 0,
            alive: Arc::new(AtomicBool::new(true)),
        }
    }
}

/// 通道子任务退出结果。
pub(crate) enum ChanExit {
    DialFailed(String),
    DownloadFailed(String),
    Stopped,
}

/// 通道测速时间轴：每片一条轴，帧到达即记 (时刻, 字节数)，片完封板转只读；全局自增号只供日志区分，来源级速度不走这里（见 worker 的 RobotState::live_speed）。
pub(crate) struct Meter {
    /// 全局测速轴号。
    pub(crate) id: u64,
    /// 开表时刻（连接开始跑数据）。
    t0: Instant,
    samples: Mutex<Vec<(Instant, u64)>>,
    done: AtomicBool,
}

impl Meter {
    /// 帧写入完成：记 (完成时刻, 本片累计写入字节)。仅本通道帧循环调用（单写者）；封板后忽略。
    /// 记累计进度而非单帧大小——窗口首尾相减即得速率，与帧大小无关。
    pub(crate) fn record(&self, progress: u64) {
        if self.done.load(Ordering::Relaxed) {
            return;
        }
        self.samples
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((Instant::now(), progress));
    }

    /// 封板：片完成，轴转只读。
    pub(crate) fn seal(&self) {
        self.done.store(true, Ordering::Relaxed);
    }

    /// 是否已有采样（首帧已到 = 过爬坡期，读预算切自适应档）。
    pub(crate) fn has_samples(&self) -> bool {
        !self.samples.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
    }

    /// 首帧延迟 ms（首采样时刻 − 开表时刻）；无采样 = None。
    pub(crate) fn first_frame_ms(&self) -> Option<u64> {
        let s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        s.first().map(|(t, _)| (*t - self.t0).as_millis() as u64)
    }

    /// 最近 1.5s 窗口的实际速率 B/s（窗口首尾累计相减 ÷ 跨度）；样本 <2 帧或跨度 <250ms → None（不胡乱预测）。
    pub(crate) fn recent_rate(&self) -> Option<f64> {
        let s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        let last = s.last()?;
        let cutoff = last.0.checked_sub(Duration::from_millis(1500))?;
        let first = s.iter().find(|x| x.0 >= cutoff)?;
        let elapsed = last.0.duration_since(first.0).as_secs_f64();
        if elapsed < 0.25 {
            return None;
        }
        Some((last.1.saturating_sub(first.1)) as f64 / elapsed)
    }

    /// 曲线折弯检测：样本按**时间中点**分前后两段（各取段内首尾点算斜率 K1/K2），
    /// K2 < 0.5×K1 = 后半段明显变缓（折弯）。样本 <4、总跨度 <1s、K1 为 0 → 不判（交给硬超时兜底）。
    pub(crate) fn bent(&self) -> bool {
        let s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        if s.len() < 4 {
            return false;
        }
        let (t0, p0) = s[0];
        let (tn, pn) = *s.last().unwrap();
        let total = tn.duration_since(t0);
        if total < Duration::from_secs(1) {
            return false;
        }
        let t_mid = t0 + total / 2;
        let Some((tm, pm)) = s.iter().find(|(t, _)| *t >= t_mid) else {
            return false;
        };
        let tm = *tm;
        let pm = *pm;
        let k1 = (pm.saturating_sub(p0)) as f64 / tm.duration_since(t0).as_secs_f64().max(0.001);
        let k2 = (pn.saturating_sub(pm)) as f64 / tn.duration_since(tm).as_secs_f64().max(0.001);
        k1 > 0.0 && k2 < 0.5 * k1
    }
}

/// 开一条新的测速轴，拿全局轴号。
fn open() -> Arc<Meter> {
    Arc::new(Meter {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        t0: Instant::now(),
        samples: Mutex::new(Vec::new()),
        done: AtomicBool::new(false),
    })
}

/// 301/302/307 相对 Location 解析成绝对 URL（跟跳专用）：url crate 处理绝对/相对/`..`/`//host`/query 全部形态，解析失败原样交回由上层报错。
pub(crate) fn resolve_location(base: &str, loc: &str) -> String {
    match url::Url::parse(base).and_then(|b| b.join(loc)) {
        Ok(u) => u.to_string(),
        Err(_) => loc.to_string(),
    }
}

/// h1 单发已退役：常驻通道复用走 upstream::h1_send_on，新拨走 h1_connect + h1_send_on；拨号入口已上收 robot（crate::robot::dial_h1，本文件经它要连接）。
/// 探大小已并入探路通道子任务（见 download_span 的 probe 分支）：并行探路、首字节胜出。

/// 流式临时文件守卫：异常/取消/任务被 abort 时删除半成品，成功后解除武装；声明顺序要早于 File，确保 Windows 上先关文件再删。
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

/// 206 响应的 Content-Range 起点必须等于请求起点；总长已定案时还必须与定案一致——镜像缓存了旧版本文件（总长不同）在这里拦下。缺失/畸形一律不算数。
pub(crate) fn check_range_start(
    resp: &hyper::Response<upstream::BoxBody>,
    want: u64,
    settled_total: Option<u64>,
) -> Result<(), String> {
    let bad = |why: &str| Err(format!("Content-Range 起点不符({why}): 要 {want}"));
    let Some(cr) = resp
        .headers()
        .get(http::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    else {
        return bad("缺失");
    };
    match upstream::parse_content_range(cr) {
        Some((start, _, total)) if start == want => {
            match (settled_total, total) {
                (_, None) if settled_total.is_some() => {
                    return Err(format!(
                        "Content-Range 总长缺失(*), 已定案 {settled_total:?}: 无法验证版本一致性, 拒绝"
                    ));
                }
                (Some(want_total), Some(got_total)) if got_total != want_total => {
                    return Err(format!(
                        "Content-Range 总长不符: 本镜像 {got_total} != 定案 {want_total} (疑似旧版本文件)"
                    ));
                }
                _ => {}
            }
            Ok(())
        }
        _ => bad(&format!("实得 {cr:?}")),
    }
}

/// 200 单流写盘：首帧已到手，余下响应体逐帧写临时文件，写完改名；总长已知时校验长度；取消只看取消旗（全局取消标志由主循环消费），读帧按 FRAME_BUDGET 兜底不无限等。
pub(crate) async fn stream_to_file(
    mut body: upstream::BoxBody,
    head: bytes::Bytes,
    total: u64,
    name: Option<&str>,
    orig_url: &str,
    dir: &str,
    cs: &CancelState,
    log: &LogFn,
) -> Result<u64, String> {
    let full = target_path_named_or_url(dir, orig_url, name)?;
    // 临时文件放 exe 同目录的临时文件夹，下完再放到目标位置（和分段下载同一套规矩）。
    let tmp = cache::part_path();
    std::fs::create_dir_all(cache::tmp_dir()).map_err(|e| format!("建临时文件夹失败: {e}"))?;
    let mut cleanup = TempCleanup {
        path: tmp.clone(),
        armed: true,
    };
    let mut file = std::fs::File::create(&tmp).map_err(|e| format!("建档失败: {e}"))?;
    let mut written = head.len() as u64;
    if cs.cancel.load(Ordering::Relaxed) {
        return Err("取消".to_string());
    }
    file.write_all(&head)
        .map_err(|e| format!("写首片失败: {e}"))?;
    TOTAL_DONE.store(written, Ordering::Relaxed);
    loop {
        if cs.cancel.load(Ordering::Relaxed) {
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
    cache::publish(&tmp, &full)?;
    cleanup.armed = false;
    (log)(&format!("[下载器] 完成: {} ({written}B)", full.display()));
    Ok(written)
}

/// 在来源的常驻通道上跑一片：已有连接直接复用；发送失败按片失败上报（来源下架），不隐式重拨；只有通道无连接或跟跳换 host 时才拨号，拨好的连接与跟跳新址写回通道供下一片复用。
/// 逐帧顺序写盘，meter 时间轴全程记录，片完把 T2 交回机器人（随 SpanDone 记账）。记账全走消息，不碰任何共享表。

async fn download_span(
    conn: &mut Option<upstream::H1Sender>,
    url: &mut String,
    start: u64,
    end: u64,
    ctx: &ChanCtx,
    cur_end: &Arc<std::sync::atomic::AtomicU64>,
    alive: &Arc<AtomicBool>,
    probe: bool,
    chan_id: u64,
) -> Result<Option<u64>, String> {
    // 续传点：这片起点往后，覆盖表里连续盖到了哪（探路片恒从头下）。整片已盖住就直接算完成。
    let have = if probe { 0 } else { cache::have_from(start, end) };
    let mut written = have;
    if start + written >= end {
        return Ok(None);
    }
    // 续传片一上来就把在途校正成真实剩余（扣掉内存块里已有的字节）：加速器按在途算 ECT 和切尾量。
    if have > 0 {
        let _ = ctx
            .robot_tx
            .send(RobotMsg::SpanStart { chan_id, in_flight: end.saturating_sub(start + written) });
    }
    let meter_label = ctx.label.clone();
    let mut cur_url = url.to_string();
    // 探路片的响应头预算放宽（大仓打包慢）；跳转腿沿用同一预算——跳转后到 codeload 更慢。
    let head_budget = if probe { PROBE_HEAD_BUDGET } else { HEAD_BUDGET };
    let (resp, meter) = 'ok: {
        let m;
        for _ in 0..MAX_HOPS {
            let cur = open(); // 每条腿开表；跳转腿零采样即弃
            if conn.is_none() {
                let host = host_of(&cur_url);
                let (dialed, _) = crate::robot::dial_h1(&host, &ctx.log)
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
            let r = upstream::h1_send_on(s, req, head_budget)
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
                (ctx.log)(&format!(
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
    // 探路响应头处理（探路片专享）：total/name/head_len 直写 ProbeState（探路通道是它的唯一写者）。
    // 先分流再校验：codeload 这类动态打包响应是 200 且无 Content-Range，走流式分支；
    // 206 起点校验（check_range_start）必须放在 200 分流之后——放前面会把流式分支挡成死路（实测大仓 codeload 全灭的根因）。
    if probe {
        if !probe::usable(&resp) {
            return Err(format!("探路: 非文件响应 {}", resp.status()));
        }
        let total = probe::total_of(&resp);
        let name = disposition_name(resp.headers());
        if resp.status() == http::StatusCode::OK {
            // 200：不支持 Range，切流式单源下载。CAS 抢流式名额：整任务只许一个 200 通道写盘，抢输的自毁
            // （此前每个拿到 200 的通道都会并发写同一个临时文件，是落盘隐患）。
            if ctx
                .cs
                .streaming
                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
            {
                (ctx.log)(&format!(
                    "[探路] 通道#{chan_id} {meter_label} 已有流式胜者, 自毁"
                ));
                return Ok(None);
            }
            {
                let mut p = ctx.probe.lock().unwrap_or_else(|e| e.into_inner());
                if total > 0 {
                    p.total = Some(total);
                }
                p.name = name.clone();
            }
            (ctx.log)(&format!(
                "[探路] 通道#{chan_id} {meter_label} 不支持 Range (200), 切换流式单源下载 (总长 {})",
                if total > 0 {
                    format!("{total}B")
                } else {
                    "未知".to_string()
                }
            ));
            let (frame, body) =
                probe::first_data_frame(resp.into_body(), Instant::now() + PROBE_FRAME_BUDGET)
                    .await;
            let head = match frame {
                probe::FirstFrame::Got(b) => b,
                probe::FirstFrame::FrameErr(e) => return Err(format!("探测首帧失败: {e}")),
                probe::FirstFrame::Ended => return Err("探测首帧前流已结束".to_string()),
                probe::FirstFrame::Timeout => return Err("探测首帧超时".to_string()),
            };
            // 首帧交机器人仲裁 probe_won（先到者胜 + 敲钟），其余探路通道据此自毁；n 如实报（这帧确实到过账）。
            let _ = ctx.robot_tx.send(RobotMsg::Data {
                chan_id,
                n: head.len() as u64,
                in_flight: 0,
                first: true,
            });
            let outcome = stream_to_file(
                body,
                head,
                total,
                name.as_deref(),
                url.as_str(),
                ctx.save_dir.as_str(),
                &ctx.cs,
                &ctx.log,
            )
            .await;
            let mut p = ctx.probe.lock().unwrap_or_else(|e| e.into_inner());
            match outcome {
                Ok(n) => p.stream_written = n,
                Err(e) => p.stream_error = Some(e),
            }
            p.stream_done = true;
            drop(p);
            return Ok(None);
        }
        // 206：起点必须等于请求起点、总长须与已定案一致（镜像缓存旧版本文件在此拦下）——先校验，后写探路态（起点错了写进 ProbeState 的就是脏账）。
        let settled = ctx.probe.lock().unwrap_or_else(|e| e.into_inner()).total;
        check_range_start(&resp, start + written, settled)?;
        {
            let mut p = ctx.probe.lock().unwrap_or_else(|e| e.into_inner());
            if total == 0 {
                drop(p);
                return Err("探路: 总长为 0（缺 Content-Range/Content-Length）".to_string());
            }
            // 总长定案：建临时文件夹 + 预分配临时文件（重复调用无事发生）。
            cache::open(total).map_err(|e| format!("探路: {e}"))?;
            p.total = Some(total);
            p.name = name;
            p.head_len = end.min(total); // 探路片落盘量：文件不足 512K 时以 total 为准
        }
        // 文件比探路片还小：终点钳到 total，收到文件尾即探路片完成，不误判"流提前结束"。
        cur_end.store(end.min(total), Ordering::Relaxed);
    }
    // 206 确认：探路 200 已提前分流进流式、探路 206 已校验过起点；非探路的分段请求在此确认 206 并校验起点。
    if resp.status() != http::StatusCode::PARTIAL_CONTENT {
        return Err(format!("{}期望 206 实得 {}", if probe { "探路: " } else { "" }, resp.status()));
    }
    if !probe {
        let settled = ctx.probe.lock().unwrap_or_else(|e| e.into_inner()).total;
        check_range_start(&resp, start + written, settled)?;
    }
    let mut body = resp.into_body();
    // 线弯确认状态（每片重置）：首次发现折弯的时刻；1s 后用新样本复查仍弯 = 确认降速。
    let mut bent_at: Option<Instant> = None;
    // 本通道累计出货：首帧标记（first）= 第一次出货，机器人据此清坏连接计数。
    let mut chan_done = 0u64;
    loop {
        // 每帧读自己攥着的终点：切尾命令由机器人直发此原子（零锁，立即生效）。
        let end_now = cur_end.load(Ordering::Relaxed);
        if ctx.cs.cancel.load(Ordering::Relaxed) {
            return Err("取消".to_string());
        }
        if probe
            && ctx
                .probe
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .probe_won
                .is_some_and(|w| w != chan_id)
        {
            // 败者：胜者已产生，自毁收场（channel_task 判 Stopped）。探路期间没往盘上写过一个字节。
            break;
        }
        if written >= end_now.saturating_sub(start) {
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
                // 探路首帧：先拦已定案的败者，省一帧重复写；胜者由机器人按消息到达序仲裁，
                // 这里的检查只读不抢——仲裁结果落地前最多多写一帧，按绝对位置幂等、无正确性影响。
                if probe
                    && written == have
                    && ctx
                        .probe
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .probe_won
                        .is_some_and(|w| w != chan_id)
                {
                    break;
                }
                if !alive.load(Ordering::Relaxed) {
                    return Err("通道已下架".to_string());
                }
                // 写帧前重读自己攥着的终点：切尾命令可能在等帧期间由机器人直发（零锁）。
                let end_now = cur_end.load(Ordering::Relaxed);
                let n = (d.len() as u64).min(end_now.saturating_sub(start + written)) as usize;
                if n == 0 {
                    continue; // 切尾后已写满新终点：丢弃这帧多余字节
                }
                // 按文件绝对位置落盘；只把"新盖住的字节"计入进度（重复下载的不计）。
                let covered = cache::write_at(start + written, &d[..n])
                    .map_err(|e| format!("写盘失败: {e}"))?;
                TOTAL_DONE.fetch_add(covered, Ordering::Relaxed);
                let first = chan_done == 0;
                chan_done += n as u64;
                // 记账交机器人：来源级时间轴 + 通道档案；自己的 meter 时间轴留本地，只报结论。
                let _ = ctx.robot_tx.send(RobotMsg::Data {
                    chan_id,
                    n: n as u64,
                    in_flight: end_now.saturating_sub(start + written + n as u64),
                    first,
                });
                meter.record(written + n as u64); // 数据包到达：大小+时刻入轴
                written += n as u64;
                // 曲线折弯检测（用最新样本，每帧隐式核对）：首记后满 1s 复查仍折弯 = 确认降速。
                if meter.bent() {
                    if bent_at.is_none() {
                        bent_at = Some(Instant::now());
                    }
                } else {
                    bent_at = None;
                }
                if bent_at.is_some_and(|t| t.elapsed() >= Duration::from_secs(1)) {
                    let v = meter.recent_rate().unwrap_or(0.0); // 折弯后的新斜率
                    let keep = (v * 0.9) as u64;
                    let new_end = (start + written + keep).min(end_now);
                    bent_at = None;
                    if new_end < end_now {
                        cur_end.store(new_end, Ordering::Relaxed);
                        let _ = ctx.robot_tx.send(RobotMsg::TailOrphan {
                            chan_id,
                            span: (new_end, end_now),
                        });
                        (ctx.log)(&format!(
                            "[自保] 通道#{chan_id} {meter_label} 降速确认, 切尾 {}B 重派",
                            end_now - new_end
                        ));
                    }
                }
            }
            Ok(Some(Err(e))) => return Err(format!("流错误: {e}")),
            Ok(None) => {
                let e_now = cur_end.load(Ordering::Relaxed);
                if written >= e_now.saturating_sub(start) {
                    break;
                }
                return Err("流提前结束".to_string());
            }
            Err(_) => {
                // 火警：静默超预算 = 异常定案。片回队统一在对账（单点，防二次回队抢别人的片）。
                let reason = format!("静默超预算 {}ms", budget.as_millis());
                meter.seal();
                (ctx.log)(&format!(
                    "[警报] 通道#{chan_id} 测速轴#{} {meter_label} {reason}",
                    meter.id
                ));
                return Err(reason);
            }
        }
    }
    // 区间读满即片完成：连接保持复用，错误路径已在上方直接返回。
    meter.seal();
    Ok(meter.first_frame_ms()) // T2 首帧爬坡由机器人随 SpanDone 记账
}

/// 通道子任务：一条常驻 h1 连接 + 一个任务接收口；从接收口收 (区间, 是否探路片) 下载，
/// 片完交机器人记账等下一片（消息通道自然排队），失败把结果交回来源协调线程。
pub(crate) async fn channel_task(
    chan_id: u64,
    initial_conn: Option<upstream::H1Sender>,
    base_url: String,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<(Span, bool)>,
    cur_end: Arc<std::sync::atomic::AtomicU64>,
    alive: Arc<AtomicBool>,
    ctx: ChanCtx,
) -> (u64, ChanExit) {
    let log = &ctx.log;
    let mut conn = match initial_conn {
        Some(s) => Some(s),
        None => {
            let t1 = Instant::now();
            let (dialed, endpoint) = match crate::robot::dial_h1(&host_of(&base_url), log).await {
                Ok(x) => x,
                Err(e) => return (chan_id, ChanExit::DialFailed(format!("建连失败: {e}"))),
            };
            if stopped(&ctx.cs) || !alive.load(Ordering::Relaxed) {
                return (chan_id, ChanExit::Stopped);
            }
            let s = match upstream::h1_connect(dialed).await {
                Ok(s) => s,
                Err(e) => return (chan_id, ChanExit::DialFailed(format!("h1 握手失败: {e}"))),
            };
            let t1_ms = t1.elapsed().as_millis() as u64;
            if stopped(&ctx.cs) || !alive.load(Ordering::Relaxed) {
                return (chan_id, ChanExit::Stopped);
            }
            // 拨号成功交机器人记账：置 Idle、记 t1。
            let _ = ctx.robot_tx.send(RobotMsg::DialOk { chan_id, t1_ms });
            (log)(&format!("[通道] 通道#{chan_id} {} ✅h1 {endpoint}", ctx.label));
            Some(s)
        }
    };
    let mut url = base_url;
    loop {
        let (span, probe) = match rx.recv().await {
            Some(s) => s,
            None => return (chan_id, ChanExit::Stopped),
        };
        let (start, end) = span;
        cur_end.store(end, Ordering::Relaxed);
        if stopped(&ctx.cs) || !alive.load(Ordering::Relaxed) {
            return (chan_id, ChanExit::Stopped);
        }
        // 领片交机器人记账：置 Busy、在途入账、重置本片计时（探路片走同一问句）。
        let _ = ctx
            .robot_tx
            .send(RobotMsg::SpanStart { chan_id, in_flight: end.saturating_sub(start) });
        match download_span(&mut conn, &mut url, start, end, &ctx, &cur_end, &alive, probe, chan_id)
            .await
        {
            Ok(t2_ms) => {
                // 探路片收场：流式胜者（body 已写到底）与败者（已切流式/胜者已产生）退场；分段胜者收满 512K 后通道留下接着干。切片不等这一刻——胜者一产生主循环就切了。
                if probe
                    && (ctx.cs.streaming.load(Ordering::Relaxed)
                        || ctx
                            .probe
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .probe_won
                            .is_some_and(|w| w != chan_id))
                {
                    return (chan_id, ChanExit::Stopped);
                }
                if probe {
                    (log)(&format!(
                        "[探路] {} 通道#{chan_id} 探路片收满 {end}B 落盘",
                        ctx.label
                    ));
                }
                // 自裁判定：终点被切尾命令改小过（< 派发原终点）= 加速器已判此通道出局，断开收工（连接随任务销毁）；它手上剩下的片随退场一起变成没人负责，主流程对账补上。
                let filled_to = cur_end.load(Ordering::Relaxed);
                if !probe && filled_to < end {
                    (log)(&format!(
                        "[来源] {} 通道#{chan_id} 切尾片收工[{start}, {filled_to}), 自裁断开",
                        ctx.label
                    ));
                    let _ = ctx.robot_tx.send(RobotMsg::SpanDone { chan_id, t2_ms });
                    return (chan_id, ChanExit::Stopped);
                }
                // 片完记账交机器人：划片、置 Idle、在途清零、记 T2、敲钟。
                let _ = ctx.robot_tx.send(RobotMsg::SpanDone { chan_id, t2_ms });
                (log)(&format!(
                    "[来源] {} 通道#{chan_id} 片完成 [{start}, {end})",
                    ctx.label
                ));
            }
            Err(e) => return (chan_id, ChanExit::DownloadFailed(e)),
        }
    }
}

#[cfg(test)]
mod meter_tests {
    use super::*;

    /// recent_rate = 最近窗口首尾累计相减 ÷ 跨度；样本不足（<2 帧或跨度 <250ms）返回 None。
    #[test]
    fn recent_rate_is_window_slope() {
        let now = Instant::now();
        let m = Meter {
            id: 0,
            t0: now,
            samples: Mutex::new(vec![
                (now - Duration::from_millis(1500), 0),
                (now - Duration::from_millis(1000), 100),
                (now - Duration::from_millis(500), 300),
                (now, 500),
            ]),
            done: AtomicBool::new(false),
        };
        // 最近 1.5s 窗口首尾：500B ÷ 1.5s ≈ 333 B/s（不是全窗平均 500/1.5=333；500/0.5s=1000 是最后 0.5s 的局部速率）。
        let r = m.recent_rate().unwrap();
        assert!((r - 333.33).abs() < 5.0, "窗口斜率 ≈333 B/s: {r}");
        // 样本 <2 帧：None。
        let m2 = Meter {
            id: 0,
            t0: now,
            samples: Mutex::new(vec![(now, 100)]),
            done: AtomicBool::new(false),
        };
        assert!(m2.recent_rate().is_none(), "单样本不预测");
    }

    /// bent = 前后半段斜率比 < 0.5（后半明显变缓）；匀速/加速/样本不足不弯。
    #[test]
    fn bent_detects_slowdown_not_rampup() {
        let now = Instant::now();
        let meter = |pts: Vec<(Instant, u64)>| Meter {
            id: 0,
            t0: now,
            samples: Mutex::new(pts),
            done: AtomicBool::new(false),
        };
        // 匀速：1.5s 均匀到 1500B → 前后斜率相等，不弯。
        let steady = meter(vec![
            (now - Duration::from_millis(1500), 0),
            (now - Duration::from_millis(1000), 500),
            (now - Duration::from_millis(500), 1000),
            (now, 1500),
        ]);
        assert!(!steady.bent(), "匀速线不弯");
        // 折弯：前 1s 快（1500B/s），后 0.5s 几乎停滞 → 后斜率 < 0.5×前。
        let bent = meter(vec![
            (now - Duration::from_millis(1500), 0),
            (now - Duration::from_millis(1000), 1500),
            (now - Duration::from_millis(500), 1520),
            (now, 1530),
        ]);
        assert!(bent.bent(), "后半变缓应判折弯");
        // 加速：后半比前半更快 → 不弯。
        let faster = meter(vec![
            (now - Duration::from_millis(1500), 0),
            (now - Duration::from_millis(1000), 100),
            (now - Duration::from_millis(500), 900),
            (now, 1500),
        ]);
        assert!(!faster.bent(), "加速线不弯");
        // 样本 <4：不判。
        let few = meter(vec![(now - Duration::from_millis(800), 0), (now, 500)]);
        assert!(!few.bent(), "样本 <4 不判");
    }
}
