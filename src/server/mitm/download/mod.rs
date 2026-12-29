//! 内置下载器：探路选优，测速认准后按磁盘缺口分片交付，失败由次优镜像顶上。
mod channel;
mod coverage;
mod template {
//! 按 settings.json 中的模板展开镜像 URL。

use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

pub(crate) const UNRESERVED_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// 替换模板占位符生成镜像 URL。
pub(crate) fn fill_template(tpl: String, mirror: &str, orig_url: &str) -> String {
    let after_scheme = orig_url
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(orig_url);
    let (_, path) = after_scheme.split_once('/').unwrap_or((after_scheme, ""));
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let owner = segs.first().copied().unwrap_or("");
    let repo = segs.get(1).copied().unwrap_or("");
    let reference = segs.get(2).copied().unwrap_or("");
    let path_rest = if segs.len() > 3 {
        segs[3..].join("/")
    } else {
        String::new()
    };
    // {url_noscheme} 去掉 scheme，兼容只认裸路径的镜像。
    let url_noscheme = after_scheme;
    let mut out = tpl
        .replace("{mirror}", mirror)
        .replace("{url}", orig_url)
        .replace("{url_noscheme}", url_noscheme)
        .replace("{owner}", owner)
        .replace("{repo}", repo)
        .replace("{ref}", reference)
        .replace("{path}", &path_rest);
    if out.contains("{url_enc}") {
        out = out.replace(
            "{url_enc}",
            &utf8_percent_encode(orig_url, UNRESERVED_SET).to_string(),
        );
    }
    out
}
}
mod worker;

use channel::{StreamCtrl, spawn_stream};
use coverage::{Coverage, Span};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use template::fill_template;
use worker::{Branch, ProbeMsg, Source, host_of, probe_task, routed, source_order};
use crate::base::{lock, LogFn};

const SLICE_COUNT: u64 = 32;
// 探路阶段共用时间预算。
const PROBE_BUDGET: Duration = Duration::from_secs(30);
const PICK_AT: Duration = Duration::from_secs(3);
const FAILOVER_TO: Duration = Duration::from_secs(2);
const FAILOVER_MIN: u64 = 1 << 20;
const WINNER_KEEP: u64 = 2 << 20;
const NO_PROGRESS_TO: Duration = Duration::from_secs(60);
const MAIN_TICK: Duration = Duration::from_millis(200);
// 200 单源流式下载，单帧等待上限 30s。
const STREAM_FRAME_BUDGET: Duration = Duration::from_secs(30);

pub type Shared = Arc<Mutex<Coverage>>;

/// 单任务闸门：进行中拒绝再次启动。
static RUNNING: AtomicBool = AtomicBool::new(false);

/// 任务结束或 panic 时复位运行标志。
struct RunningGuard;
impl Drop for RunningGuard {
    fn drop(&mut self) {
        RUNNING.store(false, Ordering::Relaxed);
    }
}

/// 下载入口，只维护内存进度。
pub fn start(url: String, handoff: bool, log: LogFn) -> Result<(), String> {
    if RUNNING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return Err("已有下载任务进行中".to_string());
    }
    let running = RunningGuard;
    let mut mirrors: Vec<(String, String)> = crate::settings::worker_mirrors()
        .into_iter()
        .filter(|m| m.on)
        .map(|m| {
            // 模板以配置为准，空模板原样拼接。
            let full = fill_template(m.template.clone(), &m.url, &url);
            (host_of(&m.url).unwrap_or_else(|| m.url.clone()), full)
        })
        .collect();
    // 原域名在路由表内才加直连来源。
    if host_of(&url).is_some_and(|h| routed(h.split(':').next().unwrap_or(&h))) {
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
    // 浏览器转交的下载按开关弹窗并切到下载页。
    if handoff && crate::settings::download_open_page() {
        crate::desktop::show_download_page_via_proxy();
    }
    tokio::spawn(async move {
        let _running = running;
        run(url, handoff, log, mirrors, cov).await;
    });
    Ok(())
}

async fn run(
    url: String,
    handoff: bool,
    log: LogFn,
    mirrors: Vec<(String, String)>,
    cov: Shared,
) {
    let save_dir = crate::settings::download_path();
    let sources: Vec<Arc<Source>> = mirrors
        .into_iter()
        .map(|(label, full)| Arc::new(Source::new(label, full)))
        .collect();
    let result = run_inner(&url, handoff, &log, &sources, &cov, &save_dir).await;
    // 收尾时关闭各来源直连通道。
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

    // 1. 各来源拨号并探路，首份合法响应头定分支。
    let (tx, rx) = mpsc::channel::<ProbeMsg>(sources.len());
    for (idx, s) in sources.iter().enumerate() {
        tokio::spawn(probe_task(idx, s.clone(), tx.clone(), log.clone()));
    }
    drop(tx);
    let branch = await_branch(rx, &sources, log).await?;
    // 206 分支：胜者首包落盘，之后从首包末尾续传。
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
        let mut g = lock(cov);
        g.open(total).map_err(|e| format!("覆盖表初始化: {e}"))?;
        g.write_at(0, &first[..head as usize])
            .map_err(|e| format!("首包落盘: {e}"))?;
    }
    publish(cov, "下载中", 0, false, None, handoff);

    // 3. 起跑：各来源分片试跑 3s 生成速度轨迹。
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

    // 4. 主循环：认准来源、均分交付、失败换源并收尾。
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
            let g = lock(cov);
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
            let full = lock(cov)
                .finish(std::path::Path::new(&save_dir), &name)?;
            (log)(&format!("[收尾] 完成: {full} ({total}B)"));
            publish(cov, "完成", 0, true, None, handoff);
            return Ok(());
        }
        if !committed && t0.elapsed() >= PICK_AT {
            // 没有来源产生 ECT 时下一拍再判断。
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
                            "{} {:.1}s (斜率 {:.0}KB/s)",
                            sources[*i].label,
                            e.ms / 1000.0,
                            e.slope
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
                commit_done = lock(cov).done();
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
                    commit_done = lock(cov).done();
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

/// 读取探路上报，通道关闭表示任务全部退出。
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

/// 由首份合法响应头确定 200/206 分支并选定来源。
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
            // 已定为分片时忽略其他来源的 200。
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

/// 200 单源顺序下载，读到流结束即完成。
async fn stream_to_end(
    cov: &Shared,
    save_dir: &str,
    name: &str,
    mut recv: ::h2::RecvStream,
    total: Option<u64>,
    handoff: bool,
    log: &LogFn,
) -> Result<(), String> {
    lock(cov)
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
            let mut g = lock(cov);
            g.write_at(pos, &chunk)
                .map_err(|e| format!("写盘: {e}"))?;
        }
        pos += chunk.len() as u64;
        publish(cov, "下载中", 0, false, None, handoff);
    }
    // 已知总长时字节数不符按失败处理。
    if let Some(t) = total {
        if pos != t {
            return Err(format!("文件长度不符: 实际 {pos}, 期望 {t}"));
        }
    }
    let full = lock(cov)
        .finish(std::path::Path::new(save_dir), name)?;
    (log)(&format!("[收尾] 完成: {full} ({pos}B)"));
    publish(cov, "完成", 0, true, None, handoff);
    Ok(())
}

/// 认准来源后停掉其余流，保留胜出片后按缺口均分交付。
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
    // 只掐其他流，胜出流不重建。
    let win = if keep_winner { start_ctrl[idx].clone() } else { None };
    let mut stopped = Vec::new();
    for s in sources {
        stopped.extend(s.kill_streams(win.as_ref()));
    }
    // 等被掐流退出后再取缺口快照。
    for t in stopped {
        let _ = t.await;
    }
    // 胜出片保留剩余 2MB，已覆盖全量则直接结束。
    let keep = match (&win, start_spans[idx]) {
        (Some(ctrl), Some(sp)) => {
            let orig_end = ctrl.cur_end.load(Ordering::Relaxed);
            let cov_end = sp.start
                + lock(cov)
                    .have_from(sp.start, orig_end);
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

    // 从落盘字节推缺口并均分为 sliceCount 份。
    let gaps = lock(cov).gaps();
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

/// 均分 S 字节为 x 片，余数分给前 r 片。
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

/// 从缺口中扣除胜出片保留段。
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

/// 将总缺口均分为 32 份并铺回实际区间。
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
    let g = lock(cov);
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

/// 取 URL 末尾文件名，忽略 query。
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

#[cfg(test)]
#[path = "../../../tests/server/mitm/download/mod.rs"]
mod tests;
