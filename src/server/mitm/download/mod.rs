//! 内置下载器：探路 → 起跑 3s 认准 ECT 最小镜像 → 胜出片留 2MB → 从磁盘缺口均分 32 份交付 →
//! 当前镜像失败由 ECT 次小顶上（仍从磁盘缺口重推，不从头）。无派发器、加速器、对账、切尾、回队。
//! mod.rs 主流程；worker.rs 来源机器人（拨号、探路、ECT）；channel.rs 流子任务（发 Range、写盘）。
mod channel;
mod coverage;
mod worker;

use channel::{StreamCtrl, spawn_stream};
use coverage::{Coverage, Span};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use worker::{Branch, ProbeMsg, Source, host_of, probe_task, routed, source_order};

use crate::server::mitm::mirror_discover::fill_template;
use crate::util::LogFn;

const SLICE_COUNT: u64 = 32;
// 整个探路阶段（拨号到分出分支）共用的时间预算。
const PROBE_BUDGET: Duration = Duration::from_secs(30);
const PICK_AT: Duration = Duration::from_secs(3);
const FAILOVER_TO: Duration = Duration::from_secs(2);
const FAILOVER_MIN: u64 = 1 << 20;
const WINNER_KEEP: u64 = 2 << 20;
const NO_PROGRESS_TO: Duration = Duration::from_secs(60);
const MAIN_TICK: Duration = Duration::from_millis(200);
// 200 流式单源整包一条流、无换源兜底，单帧等待放到 30s。
const STREAM_FRAME_BUDGET: Duration = Duration::from_secs(30);

pub type Shared = Arc<Mutex<Coverage>>;

/// 单任务闸门：tmp 临时文件、进度槽、发布收尾都是单份的，进行中拒绝二次启动。
static RUNNING: AtomicBool = AtomicBool::new(false);

/// 任务收尾复位运行标志；panic 走 unwind 的 Drop 也复位，不留死闸。
struct RunningGuard;
impl Drop for RunningGuard {
    fn drop(&mut self) {
        RUNNING.store(false, Ordering::Relaxed);
    }
}

/// 下载入口：浏览器转交 / 下载页手输 URL 共用；只写内存进度，不落日志/状态文件。
pub fn start(url: String, handoff: bool, log: LogFn) -> Result<(), String> {
    if RUNNING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return Err("已有下载任务进行中".to_string());
    }
    let mut mirrors: Vec<(String, String)> = crate::settings::worker_mirrors()
        .into_iter()
        .filter(|m| m.on && !m.invalid)
        .map(|m| {
            let tpl = if m.template.is_empty() {
                "{mirror}/{url}".to_string()
            } else {
                m.template.clone()
            };
            let full = fill_template(tpl, &m.url, &url);
            (host_of(&m.url).unwrap_or_else(|| m.url.clone()), full)
        })
        .collect();
    // 直连来源：原地址的域名在路由表里才加（robot 才能拨）
    if host_of(&url)
        .and_then(|h| h.split(':').next().map(str::to_string))
        .is_some_and(|h| routed(&h))
    {
        mirrors.push(("直连".to_string(), url.clone()));
    }
    if mirrors.is_empty() {
        return Err("没有启用的镜像, 且原地址域名不在路由表".to_string());
    }
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    let tmp = exe_dir.join(".cache").join("tmp").join("download.part");
    let cov = Arc::new(Mutex::new(Coverage::new(tmp)));
    crate::webui::reset_download_status();
    // 浏览器转交的下载：开关开着就弹出窗口并切到下载页；手动开始的下载人已在下载页，不弹。
    if handoff && crate::settings::download_open_page() {
        crate::desktop::show_download_page_via_proxy();
    }
    tokio::spawn(run(url, handoff, log, mirrors, cov));
    Ok(())
}

async fn run(
    url: String,
    handoff: bool,
    log: LogFn,
    mirrors: Vec<(String, String)>,
    cov: Shared,
) {
    let _running = RunningGuard;
    let save_dir = crate::settings::download_path();
    let sources: Vec<Arc<Source>> = mirrors
        .into_iter()
        .map(|(label, full)| Arc::new(Source::new(label, full)))
        .collect();
    let result = run_inner(&url, handoff, &log, &sources, &cov, &save_dir).await;
    // 收尾：关掉各来源的直连通道；镜像随句柄释放自然关
    for s in &sources {
        s.shutdown(&log);
    }
    if let Err(e) = result {
        (log)(&format!("[下载器] ❌ {e}"));
        publish(&cov, "失败", 0, true, Some(&e), handoff);
    }
}

async fn run_inner(
    url: &str,
    handoff: bool,
    log: &LogFn,
    sources: &[Arc<Source>],
    cov: &Shared,
    save_dir: &str,
) -> Result<(), String> {
    (log)(&format!(
"[下载器] 任务开始: {url} ({} 个来源)",
        sources.len()
    ));

    // 1. 来源线程各自拨一条常驻 h2、拨好立刻探路；第一份合法响应头定分支
    let (tx, rx) = mpsc::channel::<ProbeMsg>(sources.len());
    for (idx, s) in sources.iter().enumerate() {
        tokio::spawn(probe_task(idx, s.clone(), tx.clone(), log.clone()));
    }
    drop(tx);
    let branch = await_branch(rx, &sources, log).await?;
    // 206：探路只留首包，胜者首包先落盘，起跑从首包末尾接着分
    let (first, total, name) = match branch {
        Branch::Stream { total, name, recv } => {
            let name = if name.is_empty() {
                file_name_of(url)
            } else {
                name
            };
            return stream_to_end(cov, save_dir, &name, recv, total, handoff, log).await;
        }
        Branch::First { first, total, name, recv } => {
            drop(recv); // 探路流掐掉
            (first, total, name)
        }
    };
    let total = total.ok_or_else(|| "206 响应缺 Total".to_string())?;
    let head = (first.len() as u64).min(total);
    let name = if name.is_empty() {
        file_name_of(url)
    } else {
        name
    };
    {
        let mut g = cov.lock().unwrap_or_else(|e| e.into_inner());
        g.open(total).map_err(|e| format!("覆盖表初始化: {e}"))?;
        g.write_at(0, &first[..head as usize])
            .map_err(|e| format!("首包落盘: {e}"))?;
    }
    publish(cov, "下载中", 0, false, None, handoff);

    // 3. 起跑：拨上的来源均分首包之后的区间，各领一片跑 3s 出实测轨迹；3 秒从起跑流发出起算
    let alive: Vec<usize> = sources
        .iter()
        .enumerate()
        .filter(|(_, s)| s.dialed())
        .map(|(i, _)| i)
        .collect();
    let spans = cut_even_spans(head, total, alive.len() as u64);
    let mut start_spans: Vec<Option<Span>> = vec![None; sources.len()];
    let mut start_ctrl: Vec<Option<Arc<StreamCtrl>>> = vec![None; sources.len()];
    let t0 = Instant::now();
    for (sp, &i) in spans.iter().zip(&alive) {
        let ctrl = StreamCtrl::new(sp.end);
        let points = sources[i].points.clone();
        sources[i].add_stream(ctrl.clone());
        start_spans[i] = Some(*sp);
        start_ctrl[i] = Some(ctrl.clone());
        spawn_stream(
            sources[i].conn(),
            *sp,
            ctrl,
            cov.clone(),
            Some(points),
            t0,
            log.clone(),
            sources[i].label.clone(),
        );
    }
    (log)(&format!(
        "[下载器] 总 {total}B, {} 来源各领一片起跑 3s",
        spans.len()
    ));

    // 4. 主循环：3s 认准 / 均分交付 / 失败由 ECT 次小顶上 / 收尾
    let mut committed = false;
    let mut cur = 0usize; // 当前在用的来源：换源日志报的是它
    let mut tried = vec![false; sources.len()];
    let mut order: Vec<usize> = Vec::new();
    let mut commit_at = Instant::now();
    let mut commit_done = 0u64;
    let mut last_done = 0u64;
    let mut last_at = Instant::now();
    let mut progress_at = Instant::now();
    let mut seen_done = 0u64;
    let mut tick = tokio::time::interval(MAIN_TICK);
    loop {
        tick.tick().await;
        let (done, complete) = {
            let g = cov.lock().unwrap_or_else(|e| e.into_inner());
            (g.done(), g.is_complete())
        };
        let now = Instant::now();
        let speed = if now > last_at {
            (done.saturating_sub(last_done) as f64 / now.duration_since(last_at).as_secs_f64()) as u64
        } else {
            0
        };
        last_done = done;
        last_at = now;
        publish(cov, "下载中", speed, false, None, handoff);

        if complete {
            let full = cov
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .finish(std::path::Path::new(&save_dir), &name)?;
            (log)(&format!("[收尾] 完成: {full} ({total}B)"));
            publish(cov, "完成", 0, true, None, handoff);
            return Ok(());
        }
        if !committed && t0.elapsed() >= PICK_AT {
            // 只有有了 ECT 才认准：还没有任何来源有时间轴，就下一拍再看
            let ranked = source_order(
                &sources,
                &start_spans,
                total - done,
                t0.elapsed().as_millis() as u64,
            );
            if let Some(&(idx, _)) = ranked.first() {
                let brief: Vec<String> = ranked
                    .iter()
                    .map(|(i, e)| {
                        format!(
                            "{} {:.1}s (斜率 {:.0}KB/s 拟合度 {:.2})",
                            sources[*i].label,
                            e.ms / 1000.0,
                            e.slope,
                            e.fit
                        )
                    })
                    .collect();
                (log)(&format!("[下载器] 起跑 3s 各来源预计剩余耗时: {}", brief.join(", ")));
                order = ranked.iter().map(|&(i, _)| i).collect();
                commit(
                    &sources, cov, &start_spans, &start_ctrl, idx, true, log, &mut tried,
                )
                .await;
                committed = true;
                cur = idx;
                commit_at = Instant::now();
                commit_done = cov.lock().unwrap_or_else(|e| e.into_inner()).done();
            }
        } else if committed {
            if done.saturating_sub(commit_done) >= FAILOVER_MIN {
                commit_done = done;
                commit_at = now;
            } else if commit_at.elapsed() >= FAILOVER_TO {
                let next = order.iter().copied().find(|&i| !tried[i]);
                if let Some(idx) = next {
                    (log)(&format!(
                        "[下载器] {} 无进展, ECT 次小 {} 顶上",
                        sources[cur].label, sources[idx].label
                    ));
                    commit(
                        &sources, cov, &start_spans, &start_ctrl, idx, false, log, &mut tried,
                    )
                    .await;
                    cur = idx;
                    commit_at = Instant::now();
                    commit_done = cov.lock().unwrap_or_else(|e| e.into_inner()).done();
                }
            }
        }
        if done > seen_done {
            seen_done = done;
            progress_at = now;
        } else if now.duration_since(progress_at) >= NO_PROGRESS_TO {
            return Err(format!("长时间无进展（落盘停在 {done}B）"));
        }
    }
}

/// 探路阶段取下一条上报：整个探路共用 PROBE_BUDGET；通道关了说明探路任务全退了。
async fn next_msg(
    rx: &mut mpsc::Receiver<ProbeMsg>,
    since: Instant,
    sources: &[Arc<Source>],
) -> Result<ProbeMsg, String> {
    let left = PROBE_BUDGET.saturating_sub(since.elapsed());
    tokio::time::timeout(left, rx.recv())
        .await
        .map_err(|_| "探路超时".to_string())?
        .ok_or_else(|| {
            if sources.iter().all(|s| !s.dialed()) {
                "所有镜像拨号失败".to_string()
            } else {
                "所有镜像探路失败".to_string()
            }
        })
}

/// 等出探路分支。第一份合法响应头定分支：
/// 200 不支持分片 → 保留最先给头的来源的流，其余探路流全掐；
/// 206 支持分片 → 谁的首帧先到谁胜出，其余探路流全掐；分支定了之后别的来源的另一类头一律不理会。
/// 返回时结果通道随之关闭，落选的探路任务看到通道已关即静默收场。
async fn await_branch(
    mut rx: mpsc::Receiver<ProbeMsg>,
    sources: &[Arc<Source>],
    log: &LogFn,
) -> Result<Branch, String> {
    let t0 = Instant::now();
    let cut_others = |keep: usize| {
        for (i, s) in sources.iter().enumerate() {
            if i != keep {
                s.cut_probe();
            }
        }
    };
    let mut ranged = false; // 第一份头是 206：分支定为分片，此后不再改
    loop {
        match next_msg(&mut rx, t0, sources).await? {
            ProbeMsg::Head => ranged = true,
            // 分支已定为分片时别的来源回的 200 不理会，流丢掉即掐
            ProbeMsg::Stream { idx, total, name, recv } => {
                if !ranged {
                    cut_others(idx);
                    (log)(&format!(
                        "[探路] {} 响应 200 不支持分片, 保留它的流, 其余探路流掐掉",
                        sources[idx].label
                    ));
                    break Ok(Branch::Stream { total, name, recv });
                }
            }
            ProbeMsg::First { idx, first, total, name, recv } => {
                cut_others(idx);
                (log)(&format!(
                    "[探路] {} 首包 {}B 胜出, 所有探路流掐掉",
                    sources[idx].label,
                    first.len()
                ));
                break Ok(Branch::First {
                    first,
                    total,
                    name,
                    recv,
                });
            }
        }
    }
}

/// 200 流式单源：不支持 Range 时顺序写到底；总长可能没有（边打包边发），读到流结束即完成。
async fn stream_to_end(
    cov: &Shared,
    save_dir: &str,
    name: &str,
    mut recv: ::h2::RecvStream,
    total: Option<u64>,
    handoff: bool,
    log: &LogFn,
) -> Result<(), String> {
    cov.lock()
        .unwrap_or_else(|e| e.into_inner())
        .open(total.unwrap_or(0))
        .map_err(|e| format!("覆盖表初始化: {e}"))?;
    publish(cov, "下载中", 0, false, None, handoff);
    let mut pos = 0u64;
    loop {
        let chunk = match tokio::time::timeout(STREAM_FRAME_BUDGET, recv.data()).await {
            Ok(Some(Ok(b))) => b,
            Ok(Some(Err(e))) => return Err(format!("流式读取: {e}")),
            Ok(None) => break,
            Err(_) => return Err("流式读取超时".to_string()),
        };
        if chunk.is_empty() {
            continue;
        }
        let _ = recv.flow_control().release_capacity(chunk.len());
        {
            let mut g = cov.lock().unwrap_or_else(|e| e.into_inner());
            g.write_at(pos, &chunk)
                .map_err(|e| format!("写盘: {e}"))?;
        }
        pos += chunk.len() as u64;
        publish(cov, "下载中", 0, false, None, handoff);
    }
    // 已知总长时字节数必须吻合：上游截断不交残件报"完成"。
    if let Some(t) = total {
        if pos != t {
            return Err(format!("文件长度不符: 实际 {pos}, 期望 {t}"));
        }
    }
    let full = cov
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .finish(std::path::Path::new(save_dir), name)?;
    (log)(&format!("[收尾] 完成: {full} ({pos}B)"));
    publish(cov, "完成", 0, true, None, handoff);
    Ok(())
}

/// 掐其余流；首次认准时胜出片留 WINNER_KEEP 剩余，多的切下来；随后从磁盘缺口均分交付。
#[allow(clippy::too_many_arguments)]
async fn commit(
    sources: &[Arc<Source>],
    cov: &Shared,
    start_spans: &[Option<Span>],
    start_ctrl: &[Option<Arc<StreamCtrl>>],
    idx: usize,
    keep_winner: bool,
    log: &LogFn,
    tried: &mut [bool],
) {
    // 只掐其它流（立标记 + 物理断流）；胜者那条起跑流从头到尾不动、不重建
    let win = if keep_winner { start_ctrl[idx].clone() } else { None };
    let mut stopped = Vec::new();
    for s in sources {
        stopped.extend(s.kill_streams(win.as_ref()));
    }
    // 等被掐的流真正退出（最多再写手里已到的那一帧）再取缺口：快照一定排在所有写入之后
    for t in stopped {
        let _ = t.await;
    }
    // 胜出片留 2MB 剩余，多的切下来；若已落盘盖满则直接收工
    let keep = match (&win, start_spans[idx]) {
        (Some(ctrl), Some(sp)) => {
            let orig_end = ctrl.cur_end.load(Ordering::Relaxed);
            let cov_end = cov
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .covered_run_end(sp.start)
                .min(orig_end);
            if cov_end < orig_end {
                let new_end = if orig_end - cov_end > WINNER_KEEP {
                    cov_end + WINNER_KEEP
                } else {
                    orig_end
                };
                ctrl.cur_end.store(new_end, Ordering::Relaxed);
                Some(Span {
                    start: cov_end,
                    end: new_end,
                })
            } else {
                ctrl.alive.store(false, Ordering::Relaxed);
                None
            }
        }
        _ => None,
    };
    tried[idx] = true;

    // 从磁盘已落盘字节推缺口：扣掉胜出片保留段，其余均分 sliceCount 份
    let gaps = cov.lock().unwrap_or_else(|e| e.into_inner()).gaps();
    let gaps = subtract_span(gaps, keep);
    let remain: u64 = gaps.iter().map(|s| s.end - s.start).sum();
    let spans = gaps_even_spans(gaps, SLICE_COUNT);
    if spans.is_empty() {
        return;
    }
    if keep_winner {
        let kept = keep.map(|s| s.end - s.start).unwrap_or(0);
        (log)(&format!(
            "[下载器] 起跑 3s 认准 {} (ECT 最小), 留 {kept}B, 其余 {remain}B 按 {} 份均分得 {} 段",
            sources[idx].label,
            SLICE_COUNT,
            spans.len()
        ));
    } else {
        (log)(&format!(
            "[下载器] 顶上 {} (ECT 次小), 其余 {remain}B 按 {} 份均分得 {} 段",
            sources[idx].label,
            SLICE_COUNT,
            spans.len()
        ));
    }
    for sp in spans {
        let ctrl = StreamCtrl::new(sp.end);
        sources[idx].add_stream(ctrl.clone());
        spawn_stream(
            sources[idx].conn(),
            sp,
            ctrl,
            cov.clone(),
            None,
            Instant::now(),
            log.clone(),
            sources[idx].label.clone(),
        );
    }
}

/// q=⌊S/x⌋、r=S-qx：r 片 q+1、x-r 片 q，首尾相接。
fn cut_even_spans(start: u64, end: u64, x: u64) -> Vec<Span> {
    let s = end.saturating_sub(start);
    if s == 0 || x == 0 {
        return Vec::new();
    }
    let x = x.min(s);
    let q = s / x;
    let r = s % x;
    let mut out = Vec::with_capacity(x as usize);
    let mut cur = start;
    for i in 0..x {
        let len = q + u64::from(i < r);
        out.push(Span {
            start: cur,
            end: cur + len,
        });
        cur += len;
    }
    out
}

/// 从缺口里扣掉胜出片保留段。
fn subtract_span(gaps: Vec<Span>, keep: Option<Span>) -> Vec<Span> {
    let Some(k) = keep else {
        return gaps;
    };
    if k.end <= k.start {
        return gaps;
    }
    let mut out = Vec::new();
    for g in gaps {
        if g.end <= k.start || g.start >= k.end {
            out.push(g);
            continue;
        }
        if g.start < k.start {
            out.push(Span {
                start: g.start,
                end: k.start,
            });
        }
        if g.end > k.end {
            out.push(Span {
                start: k.end,
                end: g.end,
            });
        }
    }
    out
}

/// 把总缺口字节按 q=⌊S/32⌋、r=S-32q 均分后顺序铺回实际缺口区间。
fn gaps_even_spans(gaps: Vec<Span>, x: u64) -> Vec<Span> {
    let total: u64 = gaps.iter().map(|s| s.end - s.start).sum();
    let lengths = cut_even_spans(0, total, x);
    let mut out = Vec::new();
    let (mut gi, mut off) = (0usize, 0u64);
    for p in lengths {
        let mut need = p.end - p.start;
        while need > 0 && gi < gaps.len() {
            let avail = gaps[gi].end - (gaps[gi].start + off);
            if avail == 0 {
                gi += 1;
                off = 0;
                continue;
            }
            let take = need.min(avail);
            let start = gaps[gi].start + off;
            out.push(Span {
                start,
                end: start + take,
            });
            off += take;
            need -= take;
            if off >= gaps[gi].end - gaps[gi].start {
                gi += 1;
                off = 0;
            }
        }
    }
    out
}

fn publish(cov: &Shared, stage: &str, speed: u64, finished: bool, error: Option<&str>, handoff: bool) {
    let g = cov.lock().unwrap_or_else(|e| e.into_inner());
    crate::webui::report_download_status(serde_json::json!({
        "done": g.done(),
        "total": g.total(),
        "speed": speed,
        "stage": stage,
        "error": error.unwrap_or(""),
        "finished": finished,
        "handoff": handoff,
    }));
}

#[cfg(test)]
mod tests {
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
        RUNNING.store(true, Ordering::SeqCst);
        let err = start("https://x/y".into(), false, std::sync::Arc::new(|_| {}))
            .err()
            .expect("进行中应被拒");
        assert!(err.contains("已有下载任务进行中"), "实际: {err}");
        RUNNING.store(false, Ordering::SeqCst);
    }
}

/// URL 末尾文件名（去掉 query）。
fn file_name_of(url: &str) -> String {
    let path = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let path = path.split('?').next().unwrap_or(path);
    let seg = path.rsplit('/').next().unwrap_or("download");
    if seg.is_empty() {
        "download".to_string()
    } else {
        seg.to_string()
    }
}
