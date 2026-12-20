//! 通道子任务：一条常驻 h1 连接 + 一个任务接收口，收区间逐帧写盘；跟跳、切尾识别、测速轴都在这一侧。
//! 共享状态（TaskTable/RobotState/Span 等）定义在 worker.rs，字段标 pub(crate) 供两侧读写；
//! 本文件对编排侧暴露 ChanState/ChanStat/ChanExit/Meter/channel_task。

use super::*;
use crate::server::mitm::download::worker::{chan_alive, chan_mut, stopped, RobotState, Span, TaskTable};
use crate::robot::hands::Dialed;
use crate::server::mitm::download::{cache, probe};
use crate::server::upstream::{self};
use crate::util::LogFn;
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

/// 爬坡预算：首帧未到的等待上限。3s 没首帧就判失败下架——和加速器 3s 启动对齐，
/// 让卡首帧的坏来源在加速器筛选前退干净。
const TTFB_BUDGET: Duration = Duration::from_secs(3);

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
    /// 本通道手上的完整区间（当前在下的 + 排队待下）：这就是"谁负责哪"的名单，
    /// 对账时据此区分"有人负责"和"没人管"。
    pub(crate) spans: Vec<Span>,
    /// 本通道累计下过的字节（面板显示用）。
    pub(crate) done: u64,
    /// 本通道这轮被分配到的总字节（面板显示用，派片时累加）。
    pub(crate) want: u64,
    /// 本片首个数据字节到达时刻 / 本片已写字节数：算这条通道自己在这一片上的实际速率。
    /// 来源级速度会被同源的快通道带高，看不出一条在龟速爬的连接（实测收尾时一片攥在龟速连接手里 10 秒）。
    pub(crate) piece_at: Option<Instant>,
    pub(crate) piece_bytes: u64,
    /// 最近一片的时间轴；起跑3s用它算一次来源级速度，之后空闲也留着。
    /// 下一片开新轴替换，全局自增 id 区分。
    pub(crate) last_meter: Option<Arc<Meter>>,
    /// 通道自持终点原子（账上只登记引用）：通道领片写原始终点，切尾命令由来源线程直发改小；
    /// 下载循环每帧读它，零锁、命令立即生效。
    pub(crate) cur_end: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl ChanStat {
    /// 新通道登记：记账字段（done/last_meter/cur_end/piece_at/piece_bytes）全零起步。
    pub(crate) fn new(id: u64, state: ChanState, in_flight: u64, spans: Vec<Span>, want: u64) -> Self {
        Self {
            id,
            state,
            in_flight,
            spans,
            done: 0,
            want,
            last_meter: None,
            cur_end: None,
            piece_at: None,
            piece_bytes: 0,
        }
    }
}

/// 通道子任务退出结果。
pub(crate) enum ChanExit {
    DialFailed(String),
    DownloadFailed(String),
    Stopped,
}

/// 通道测速时间轴：每片一条轴，帧到达即记 (时刻, 字节数)；片完封板转只读。
/// 全局自增号只供日志区分；来源级速度不走这里（见 worker 的 RobotState::live_speed）。
pub(crate) struct Meter {
    /// 全局测速轴号。
    pub(crate) id: u64,
    /// 开表时刻（连接开始跑数据）。
    t0: Instant,
    samples: Mutex<Vec<(Instant, u64)>>,
    done: AtomicBool,
}

impl Meter {
    /// 帧到达：记 (到达时刻, 数据包大小)。仅本通道帧循环调用（单写者）；封板后忽略。
    pub(crate) fn record(&self, n: u64) {
        if self.done.load(Ordering::Relaxed) {
            return;
        }
        self.samples
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((Instant::now(), n));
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

/// 分段下载 h1 腿：表内按路由表分类，和代理主路径同一条规则——
/// 内容域全候选并发竞速（复用 robot 的竞速，每条腿做成无 SNI 的 h1 连接）；
/// 会话域走无SNI 串发（游标/候选照旧，3b0bef8 配方）。表外走 SNI=host 现成 h1 拨号。
/// 返回 (裸 TLS 连接, 端点描述)；hyper http1 握手交给 h1_stream。
pub(crate) async fn dial_h1(host: &str, log: &LogFn) -> Result<(Dialed, String), String> {
    if crate::robot::route::is_content(host) {
        // 内容域（如 release-assets）：候选并发拨，谁先通用谁。走串发的话每个死 IP 都要干等 1.5s 超时，
        // 而且会被 h2 连接池的认领跳过候选（实测 4 个候选只试 1 个就判死）。
        return crate::robot::race_h1(host).await;
    }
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
/// 探大小已并入探路通道子任务（见 download_span 的 probe 分支）：并行探路、首字节胜出。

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

/// 206 响应的 Content-Range 起点必须等于请求起点：镜像把区间算错/无视 Range 时，
/// 字节会静静地写进错误位置——文件大小对、内容错，事后无从发现。缺失/畸形一律不算数。
pub(crate) fn check_range_start(resp: &hyper::Response<upstream::BoxBody>, want: u64) -> Result<(), String> {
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

/// 200 单流写盘：首帧已到手，余下响应体逐帧写临时文件，写完改名；总长已知时校验长度。
/// 取消只看任务表状态（全局取消标志由主循环消费）；读帧按 FRAME_BUDGET 兜底不无限等。
pub(crate) async fn stream_to_file(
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
    // 临时文件放 exe 同目录的临时文件夹，下完再放到目标位置（和分段下载同一套规矩）。
    let tmp = cache::part_path();
    std::fs::create_dir_all(cache::tmp_dir()).map_err(|e| format!("建临时文件夹失败: {e}"))?;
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
    cache::publish(&tmp, &full)?;
    cleanup.armed = false;
    (log)(&format!("[下载器] 完成: {} ({written}B)", full.display()));
    Ok(written)
}

/// 在来源的常驻通道上跑一片：已有连接直接复用；发送失败按片失败上报（来源下架），不隐式重拨；
/// 只有通道无连接或跟跳换 host 时才拨号，拨好的连接与跟跳新址写回通道供下一片复用。
/// 逐帧顺序写盘，meter 时间轴全程记录，片完回写 T2/速度档案。

async fn download_span(
    conn: &mut Option<upstream::H1Sender>,
    url: &mut String,
    start: u64,
    end: u64,
    table: &Arc<Mutex<TaskTable>>,
    robot: &Arc<Mutex<RobotState>>,
    cur_end: &Arc<std::sync::atomic::AtomicU64>,
    probe: bool,
    save_dir: &str,
    chan_id: u64,
    log: &LogFn,
) -> Result<(), String> {
    // 续传点：这片起点往后，覆盖表里连续盖到了哪（探路片恒从头下）。整片已盖住就直接算完成。
    let have = if probe { 0 } else { cache::have_from(start, end) };
    let mut written = have;
    if start + written >= end {
        return Ok(());
    }
    // 续传片一上来就把在途校正成真实剩余（扣掉内存块里已有的字节）：加速器按在途算 ECT 和切尾量。
    {
        let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = chan_mut(&mut s, chan_id) {
            c.in_flight = end.saturating_sub(start + written);
        }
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
            let cur = open(); // 每条腿开表；跳转腿零采样即弃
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
    check_range_start(&resp, start + written)?;
    // 探路响应头处理（探路片专享）：total/name 入表；200 不支持 Range 则本通道转流式写到底。
    if probe {
        if !probe::usable(&resp) {
            return Err(format!("探路: 非文件响应 {}", resp.status()));
        }
        let total = probe::total_of(&resp);
        let name = disposition_name(resp.headers());
        if resp.status() == http::StatusCode::OK {
            // 200：不支持 Range，切流式单源下载。本通道即胜者（首帧到手即广播），body 写临时文件到底。
            {
                let mut t = table.lock().unwrap();
                t.streaming = true;
                if total > 0 {
                    t.total = Some(total);
                }
                t.name = name.clone();
            }
            (log)(&format!(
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
            {
                let mut t = table.lock().unwrap();
                if !t.first_win {
                    t.first_win = true;
                    t.probe_won = Some(chan_id);
                }
                t.bell.notify_one();
            }
            let outcome = stream_to_file(
                body,
                head,
                total,
                name.as_deref(),
                url.as_str(),
                save_dir,
                table,
                log,
            )
            .await;
            let mut t = table.lock().unwrap();
            match outcome {
                Ok(n) => t.stream_written = n,
                Err(e) => t.stream_error = Some(e),
            }
            t.stream_done = true;
            t.bell.notify_one();
            return Ok(());
        }
        let mut t = table.lock().unwrap();
        if total == 0 {
            drop(t);
            return Err("探路: 总长为 0（缺 Content-Range/Content-Length）".to_string());
        }
        // 总长定案：建临时文件夹 + 预分配临时文件（重复调用无事发生）。
        cache::open(total).map_err(|e| format!("探路: {e}"))?;
        t.total = Some(total);
        t.name = name;
        t.head_len = end.min(total); // 探路片落盘量：文件不足 512K 时以 total 为准
        drop(t);
        // 文件比探路片还小：终点钳到 total，收到文件尾即探路片完成，不误判"流提前结束"。
        cur_end.store(end.min(total), Ordering::Relaxed);
    }
    // 206 校验两路合一：探路支 usable() 挡非 2xx、200 流式已提前返回，到此必是 206 或错。
    if resp.status() != http::StatusCode::PARTIAL_CONTENT {
        return Err(format!("{}期望 206 实得 {}", if probe { "探路: " } else { "" }, resp.status()));
    }
    // 运行中就把轴存进机器人：起跑3s要用第一批通道的时间轴算来源速度，不能等片完封板。
    // 速率读已有 samples，未封板也能算；片完再存一次封板值覆盖。
    {
        let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = chan_mut(&mut s, chan_id) {
            c.last_meter = Some(meter.clone());
        }
    }
    let mut body = resp.into_body();
    loop {
        // 每帧读自己攥着的终点：切尾命令由来源线程直发此原子（零锁，立即生效）。
        let end_now = cur_end.load(Ordering::Relaxed);
        {
            let t = table.lock().unwrap();
            if t.cancel {
                return Err("取消".to_string());
            }
            if probe && t.first_win && t.probe_won != Some(chan_id) {
                // 败者：胜者已产生，自毁收场（channel_task 判 Stopped）。探路期间没往盘上写过一个字节。
                break;
            }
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
                // 探路首帧：先抢胜出、再落盘。所有探路通道下的是同一段 [0, 512K)，谁抢到谁写；
                // 其余的丢弃这一帧退场，省下重复下载。按绝对位置写盘后这已不是正确性的依赖，
                // 但循环顶部的败者检查管不到"正在等帧"的通道，所以仍要在这里拦一道。
                if probe && written == have {
                    let mut t = table.lock().unwrap();
                    if t.first_win && t.probe_won != Some(chan_id) {
                        break;
                    }
                    if !t.first_win {
                        t.first_win = true;
                        t.probe_won = Some(chan_id);
                        t.bell.notify_one();
                        drop(t);
                        (log)(&format!(
                            "[探路] 通道#{chan_id} {meter_label} 首字节胜出, 其余探路通道自毁"
                        ));
                    }
                }
                // 持 robot 锁重读当前终点再写盘：切尾消息可能在 await frame() 期间生效，
                // 用循环开头读的 end_now 会越过被切后的界、把字节写进已回队的区间。
                let n = {
                    let mut s = robot.lock().unwrap_or_else(|e| e.into_inner());
                    if !chan_alive(&s, chan_id) {
                        return Err("通道已下架".to_string());
                    }
                    // 写帧前重读自己攥着的终点：切尾命令可能在等帧期间由来源线程直发（零锁）。
                    let end_now = cur_end.load(Ordering::Relaxed);
                    let n = (d.len() as u64).min(end_now.saturating_sub(start + written)) as usize;
                    if n == 0 {
                        continue; // 切尾后已写满新终点：丢弃这帧多余字节
                    }
                    // 按文件绝对位置落盘；只把"新盖住的字节"计入进度（重复下载的不计）。
                    let covered = cache::write_at(start + written, &d[..n])
                        .map_err(|e| format!("写盘失败: {e}"))?;
                    TOTAL_DONE.fetch_add(covered, Ordering::Relaxed);
                    s.note_data(n as u64);
                    if let Some(c) = chan_mut(&mut s, chan_id) {
                        let first_data = c.done == 0;
                        c.done += n as u64;
                        c.in_flight = end_now.saturating_sub(start + written + n as u64);
                        c.piece_bytes += n as u64;
                        if c.piece_at.is_none() {
                            c.piece_at = Some(Instant::now());
                        }
                        if first_data {
                            s.duds = 0; // 新连接首次出货：这个来源新拨是健康的，坏连接计数清零
                        }
                    }
                    n
                };
                meter.record(d.len() as u64); // 数据包到达：大小+时刻入轴
                written += n as u64;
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
    meter.seal();
    // 把这条封板的时间轴留给机器人——空闲也留着，起跑3s算来源速度用。
    // T2 首帧爬坡写回本来源；在途清零。速度不进表。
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

/// 通道子任务：一条常驻 h1 连接 + 一个任务接收口；从接收口收区间下载，
/// 片完置待机等下一片，消息通道自然排队；失败把结果交回来源协调线程。
pub(crate) async fn channel_task(
    chan_id: u64,
    initial_conn: Option<upstream::H1Sender>,
    base_url: String,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Span>,
    table: Arc<Mutex<TaskTable>>,
    robot: Arc<Mutex<RobotState>>,
    label: String,
    log: LogFn,
    save_dir: String,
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
                let cancel_streaming = stopped(&table);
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
                let cancel_streaming = stopped(&table);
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
    // 通道自持终点：领片时写原始终点；切尾命令由来源线程直发此原子（见 CutTail 处理），
    // 下载循环每帧读它，零锁、立即生效。收满被改小的终点 = 被切，自裁断开。
    let cur_end = Arc::new(std::sync::atomic::AtomicU64::new(0));
    {
        let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = chan_mut(&mut r, chan_id) {
            c.cur_end = Some(cur_end.clone());
        }
    }
    loop {
        let span = match rx.recv().await {
            Some(s) => s,
            None => return (chan_id, ChanExit::Stopped),
        };
        let (start, end) = span;
        cur_end.store(end, Ordering::Relaxed);
        // 探路片识别：分片未就绪时收到 [0, 512K) 即探路片（正式起步片首片必盖过 512K，不会撞形）。
        let probe = {
            let t = table.lock().unwrap();
            !t.spans_ready && start == 0 && end == super::probe::PROBE_LEN
        };
        {
            let cancel_streaming = stopped(&table);
            let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
            if cancel_streaming || !chan_alive(&r, chan_id) {
                return (chan_id, ChanExit::Stopped);
            }
            if let Some(c) = chan_mut(&mut r, chan_id) {
                c.state = ChanState::Busy;
                c.in_flight = end.saturating_sub(start);
                c.piece_at = None; // 新片开新账：这条通道在本片上的自身速率从首字节起算
                c.piece_bytes = 0;
            }
            // 来源起跑基准：第一条通道开跑那一刻记下，来源线程据此计时 3s 记速度并说 ok。
            if r.run_at.is_none() {
                r.run_at = Some(Instant::now());
            }
        }
        match download_span(
            &mut conn,
            &mut url,
            start,
            end,
            &table,
            &robot,
            &cur_end,
            probe,
            &save_dir,
            chan_id,
            &log,
        )
        .await
        {
            Ok(()) => {
                // 探路片收场：流式胜者（body 已写到底）与败者（胜者已产生）退场；
                // 分段胜者收满 512K 后通道留下接着干。切片不等这一刻——胜者一产生主循环就切了。
                if probe {
                    let t = table.lock().unwrap();
                    if t.streaming || (t.first_win && t.probe_won != Some(chan_id)) {
                        drop(t);
                        return (chan_id, ChanExit::Stopped);
                    }
                    drop(t);
                    (log)(&format!(
                        "[探路] {label} 通道#{chan_id} 探路片收满 {end}B 落盘"
                    ));
                }
                // 自裁判定：终点被切尾命令改小过（< 派发原终点）= 加速器已判此通道出局，
                // 断开收工（连接随任务销毁）。它手上剩下的片随退场一起变成没人负责，主流程对账补上。
                let filled_to = cur_end.load(Ordering::Relaxed);
                if !probe && filled_to < end {
                    (log)(&format!(
                        "[来源] {label} 通道#{chan_id} 切尾片收工[{start}, {filled_to}), 自裁断开"
                    ));
                    return (chan_id, ChanExit::Stopped);
                }
                let still = {
                    let mut r = robot.lock().unwrap_or_else(|e| e.into_inner());
                    match chan_mut(&mut r, chan_id) {
                        None => false,
                        Some(c) => {
                            // 只划掉这一条：按起点找第一条（切尾只缩终点、起点不变，整段比对会对不上切过尾的片）。
                            // 不能按起点全划——探路片 [0,512K) 和首片 [0,…) 起点相同，全划会把首片也划成没人负责。
                            if let Some(pos) = c.spans.iter().position(|s| s.0 == span.0) {
                                c.spans.remove(pos);
                            }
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
                table.lock().unwrap().bell.notify_one();
            }
            Err(e) => return (chan_id, ChanExit::DownloadFailed(e)),
        }
    }
}
