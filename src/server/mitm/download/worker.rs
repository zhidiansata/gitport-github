//! 来源机器人（每来源一个协调线程）：不拨号——建第 0 条空闲通道子任务（子任务自拨号），就绪（DialOk）后交付主流程
//! 开局给的探路片（先建后给），经营本来源全部通道子任务——
//! 收主流程派发器指令（新建通道 / 转发给已有通道 / 切尾）与通道子任务的记账消息（拨号成功/领片/帧到货/片完）统一记账，
//! 收通道子任务退出并统一收口。RobotState 线程私有无锁（唯一写者就是本 select 循环），被问才给快照，不自派发不自加速。
//! 主流程（派发器/加速器/对账/收尾）在 mod.rs 的 run()；起步片不再由机器人自领——分片就绪后由派发器按 ECT 派（含给没通道的来源新建通道）。

use super::*;
// BodyExt 仅测试经 use super::* 复用（map_err 于 Empty 体）；release 生产路径不碰，避免警告。
#[cfg(test)]
use http_body_util::BodyExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use channel::{channel_task, ChanExit, ChanState, ChanStat};

/// 来源速度的计时窗口：最近这么多秒内的到货字节 ÷ 计时跨度。
const SPEED_WINDOW: Duration = Duration::from_secs(2);
/// 速度最短计时跨度：短于它不可信（开头几帧常是连发到达，会算出天文数字），记 0 = 暂无可信速度。
const SPEED_MIN_SPAN: Duration = Duration::from_millis(250);

/// URL 拼镜像：无模板走前缀裸拼；有模板共用用法探测的 fill_template（含 {url_enc}）。
fn mirror_url(mirror: &str, template: &str, orig_url: &str) -> String {
    if template.is_empty() {
        format!("{mirror}/{orig_url}")
    } else {
        crate::server::mitm::mirror_discover::fill_template(
            template.to_string(),
            mirror,
            orig_url,
        )
    }
}

/// 来源身份：镜像（前缀/模板 + 原始 URL）或直连；来源线程据此拨号。
pub(crate) enum SourceKind {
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
    pub(crate) fn initial_url(&self) -> String {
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

/// 机器人自己攥着的状态——线程私有，通道子任务经记账消息报账，被问才给快照。
pub(crate) struct RobotState {
    pub(crate) label: String,
    /// 面板稳定键（label0，直连不带 IP）。
    pub(crate) panel_key: String,
    pub(crate) base_url: String,
    pub(crate) done: u64,
    pub(crate) dying: bool,
    pub(crate) t1_ms: u64,
    pub(crate) t2_ms: u64,
    /// 来源级速度 B/ms：最近一个计时窗口内的到货字节 ÷ 跨度，每拍现算；全空闲时保留上次数值（空闲不等于慢），派发器/加速器按它算 ECT。
    pub(crate) speed: f64,
    /// 最近到货时间轴 (时刻, 字节)：本来源所有通道每写一帧记一笔，只留计时窗口内的。
    pub(crate) recent: std::collections::VecDeque<(Instant, u64)>,
    /// 本来源首个数据字节到达时刻：速度计时起点（不含建连/等首字节）。
    pub(crate) first_data_at: Option<Instant>,
    /// 起跑基准时刻（第一条通道开跑），用于计时 3s。
    pub(crate) run_at: Option<Instant>,
    /// 静默超时/拨号失败的冷却截止：期间派发器跳过本来源；出货或到期解封。
    pub(crate) cool_until: Option<Instant>,
    pub(crate) chans: Vec<ChanStat>,
}

impl RobotState {
    /// 到货记账：本来源任一通道写下一帧就记一笔（机器人收到 Data 记账消息调用）。
    pub(crate) fn note_data(&mut self, n: u64) {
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

    /// 来源级现速 (B/ms)：最近一个计时窗口内的到货字节 ÷ 计时跨度（总字节÷时间跨度口径）；
    /// 跨度 = min(窗口, 自首字节起的时间)：刚起步的来源按实际时长算，不因窗口没填满被低估；跨度不足 SPEED_MIN_SPAN 记 0（开头几帧连发，算出来不是吞吐）。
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
            cooling: self.cool_until.is_some_and(|t| t > now),
            chans: self
                .chans
                .iter()
                .map(|c| ChanReport {
                    id: c.id,
                    state: c.state,
                    in_flight: c.in_flight,
                    spans: c.spans.clone(),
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

/// 按通道号定位机器人内通道档案。
pub(crate) fn chan_mut<'a>(s: &'a mut RobotState, chan_id: u64) -> Option<&'a mut ChanStat> {
    s.chans.iter_mut().find(|c| c.id == chan_id)
}

/// 通道子任务的共享件（每通道克隆一份）：取消/探路态 + 机器人电话线 + 本来源身份。
#[derive(Clone)]
pub(crate) struct ChanCtx {
    pub(crate) cs: Arc<CancelState>,
    pub(crate) probe: Arc<Mutex<ProbeState>>,
    pub(crate) robot_tx: tokio::sync::mpsc::UnboundedSender<RobotMsg>,
    pub(crate) label: String,
    pub(crate) log: LogFn,
    pub(crate) save_dir: String,
}

/// 机器人登记新通道：档案入名单；通道自持终点原子与存活旗由机器人造、句柄交通道子任务
/// （切尾由机器人直改终点原子，帧循环每帧读存活旗自毁）。
fn register_chan(
    s: &mut RobotState,
    id: u64,
    state: ChanState,
    in_flight: u64,
    spans: Vec<Span>,
    want: u64,
) -> (Arc<AtomicU64>, Arc<AtomicBool>) {
    let mut c = ChanStat::new(id, state, in_flight, spans, want);
    let cur_end = Arc::new(AtomicU64::new(0));
    c.cur_end = Some(cur_end.clone());
    let alive = c.alive.clone();
    s.chans.push(c);
    (cur_end, alive)
}

/// 摘除通道：存活旗清零（通道帧循环见旗即自毁）+ 两条名单（发送口集合 + 机器人档案）划掉 + 敲对账钟；duds 计数与日志归调用方。
fn drop_chan(
    s: &mut RobotState,
    channels: &mut Vec<(u64, tokio::sync::mpsc::UnboundedSender<(Span, bool)>)>,
    cs: &CancelState,
    bell: &tokio::sync::Notify,
    chan_id: u64,
) {
    channels.retain(|(id, _)| *id != chan_id);
    if let Some(c) = chan_mut(s, chan_id) {
        c.alive.store(false, Ordering::Relaxed);
    }
    s.chans.retain(|c| c.id != chan_id);
    note_orphan(cs, bell);
}

/// 有通道退场/被切：名单变了，可能留下没人负责的区间。置孤儿旗 + 敲钟，主流程立刻对账。
fn note_orphan(cs: &CancelState, bell: &tokio::sync::Notify) {
    cs.orphan_flag.store(true, Ordering::Relaxed);
    bell.notify_one();
}

/// 来源下架：标死，并从"谁负责哪"的名单里划掉全部通道（存活旗一并清零）；
/// 通道手上的片不用交——落盘是按绝对位置写的，谁下过多少磁盘上都有数；
/// 没人负责的区间由主流程对账（覆盖表 vs 名单）自然看见并重新派。
fn retire_source(s: &mut RobotState) {
    s.dying = true;
    for c in &s.chans {
        c.alive.store(false, Ordering::Relaxed);
    }
    s.chans.clear();
}

/// 来源协调线程：不拨号——建第 0 条空闲通道子任务（子任务自拨号），就绪（DialOk）后交付主流程开局给的探路片，自己只管本来源：
/// 收派发器通知（新建通道 / 转发给已有通道 / 切尾）、收通道子任务的记账与退出消息、失败时统一收口。
pub(super) async fn source_worker(
    label0: String,
    kind: SourceKind,
    save_dir: String,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<RobotMsg>,
    bell: Arc<tokio::sync::Notify>,
    cs: Arc<CancelState>,
    probe: Arc<Mutex<ProbeState>>,
    robot_tx: tokio::sync::mpsc::UnboundedSender<RobotMsg>,
    log: LogFn,
    probe_span: Span,
) {
    // 退出即销活 + 面板移除：无论哪条路径 return，都减全局计数、把本来源从面板彻底删掉。
    struct AliveGuard(Arc<CancelState>, String);
    impl Drop for AliveGuard {
        fn drop(&mut self) {
            self.0.alive_workers.fetch_sub(1, Ordering::Relaxed);
            ui_remove(&self.1);
        }
    }
    let _alive = AliveGuard(cs.clone(), label0.clone());

    // 机器人自己攥状态（线程私有，无锁）；通道子任务只经消息报账。
    let mut s = RobotState {
        label: label0.clone(),
        panel_key: label0.clone(),
        base_url: String::new(),
        done: 0,
        dying: false,
        t1_ms: 0,
        t2_ms: 0,
        speed: 0.0,
        recent: std::collections::VecDeque::new(),
        first_data_at: None,
        run_at: None,
        cool_until: None,
        chans: Vec::new(),
    };
    s.base_url = kind.initial_url();

    // 不拨号：直接建第 0 条空闲通道子任务（子任务自拨号）。探路片先记进名单：它是 [0, 512K)
    // 这段区间的负责人（探路片不进 want 账，只占名单），主循环在胜者一产生就切片，对账要能看到这段有人负责。
    let chan0 = CHAN_SEQ.fetch_add(1, Ordering::Relaxed);
    let (cur_end, alive) = register_chan(&mut s, chan0, ChanState::Dial, 0, vec![probe_span], 0);

    // 本来源机器人持有全部通道子任务与其任务发送口；建与给分离：此刻不发片，
    // 通道拨好报就绪（DialOk）后才交付探路片。
    let mut js: tokio::task::JoinSet<(u64, ChanExit)> = tokio::task::JoinSet::new();
    let (tx0, rx0) = tokio::sync::mpsc::unbounded_channel::<(Span, bool)>();
    let mut channels: Vec<(u64, tokio::sync::mpsc::UnboundedSender<(Span, bool)>)> =
        vec![(chan0, tx0.clone())];
    let mut ctx = ChanCtx {
        cs: cs.clone(),
        probe: probe.clone(),
        robot_tx: robot_tx.clone(),
        label: label0.clone(),
        log: log.clone(),
        save_dir: save_dir.clone(),
    };
    js.spawn(channel_task(chan0, s.base_url.clone(), rx0, cur_end, alive, ctx.clone()));

    let mut label = label0.clone();
    // 建连日志只发一次（首条通道就绪时）；探路片只交付一次。
    let mut connect_logged = false;
    let mut probe_handed = false;
    // 起跑3s ok 的日志只发一次（就绪状态不再被任何逻辑读取，故用局部旗不用字段）。
    let mut ready_logged = false;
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
                // 被问：现查自己的第一手状态回执，不读任何共享表。
                let _ = reply.send(s.report());
            }
            SrcEv::Msg(RobotMsg::CutTail { chan_id, start, new_end, reply }) => {
                // 加速器精确切尾：找到通道当前片（按起点），把终点缩到 new_end（通道自持原子，零锁立即生效）。
                // 实际尾段起点 = max(new_end, 已落盘连续覆盖)——切尾消息在路上时通道可能又写了一截，写过的部分不算尾段。
                // 切成功的尾段经回执交加速器拆片重派（不走对账，防双派）；没切到（已换片/完成/写满）无孤儿，区间归属不变。
                let mut tail: Option<Span> = None;
                if let Some(c) = chan_mut(&mut s, chan_id) {
                    if let Some(span) = c.spans.iter_mut().find(|(a, _)| *a == start) {
                        let old_end = span.1;
                        if new_end > start && new_end < old_end {
                            span.1 = new_end;
                            if let Some(ce) = &c.cur_end {
                                ce.store(new_end, Ordering::Relaxed);
                            }
                            let covered = cache::covered_run_end(start);
                            let tail_start = new_end.max(covered);
                            if tail_start < old_end {
                                tail = Some((tail_start, old_end));
                            }
                        }
                    }
                }
                let _ = reply.send(tail);
            }
            SrcEv::Msg(RobotMsg::Dispatch(m)) => {
                match m.target {
                    DispatchTarget::NewChannel => {
                        let new_id = CHAN_SEQ.fetch_add(1, Ordering::Relaxed);
                        let accepted = !stopped(&cs)
                            && !s.dying
                            && !s.chans.iter().any(|c| c.state == ChanState::Dial);
                        if !accepted {
                            // 拒单：片不在任何人名单上，置孤儿旗敲钟，主流程对账把它切回队列。
                            note_orphan(&cs, &bell);
                        } else {
                            let len = m.span.1.saturating_sub(m.span.0);
                            let (cur_end, alive) =
                                register_chan(&mut s, new_id, ChanState::Dial, len, vec![m.span], len);
                            let (tx, crx) = tokio::sync::mpsc::unbounded_channel::<(Span, bool)>();
                            channels.push((new_id, tx.clone()));
                            // 先建后给：只建空闲子任务（子任务自拨号），片等它报就绪（DialOk）再交付。
                            js.spawn(channel_task(
                                new_id,
                                s.base_url.clone(),
                                crx,
                                cur_end,
                                alive,
                                ctx.clone(),
                            ));
                            (log)(&format!("[扩容] 通道#{new_id} {label} 拨号中"));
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
                            added = !stopped(&cs)
                                && !s.dying
                                && chan_mut(&mut s, chan_id).is_some_and(|c| {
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
                                });
                            if added && sender.send((m.span, false)).is_ok() {
                                done = true;
                            }
                        }
                        if !done {
                            if added {
                                if let Some(c) = chan_mut(&mut s, chan_id) {
                                    c.spans.retain(|r| *r != m.span);
                                }
                            }
                            // 拒单/转发失败：片成孤儿，主流程对账回队。
                            note_orphan(&cs, &bell);
                        }
                    }
                }
                bell.notify_one();
            }
            SrcEv::Msg(RobotMsg::DialOk { chan_id, t1_ms, endpoint }) => {
                s.t1_ms = t1_ms;
                if let Some(c) = chan_mut(&mut s, chan_id) {
                    c.state = ChanState::Idle;
                }
                // 建连日志 + 面板名带端点：每来源一次（首条通道就绪时）。
                if !connect_logged {
                    connect_logged = true;
                    if label0 == "直连" {
                        label = format!("直连 {endpoint}");
                        s.label = label.clone();
                        ctx.label = label.clone();
                    }
                    (log)(&format!("[建连] {label0} ✅h1 {endpoint}"));
                }
                // 先建后给：通道就绪才交付名下首片；第 0 通道交付的是主流程开局给的探路片。
                let is_probe = chan_id == chan0 && !probe_handed;
                if is_probe {
                    probe_handed = true;
                }
                let sender = channels
                    .iter()
                    .find(|(id, _)| *id == chan_id)
                    .map(|(_, tx)| tx.clone());
                let span = chan_mut(&mut s, chan_id).and_then(|c| c.spans.first().copied());
                match (sender, span) {
                    (Some(sender), Some(span)) => {
                        if sender.send((span, is_probe)).is_err() {
                            if is_probe {
                                (log)(&format!("[来源] {label} 探路片发送失败, 来源下架"));
                                channels.clear();
                                retire_source(&mut s);
                                note_orphan(&cs, &bell);
                                js.abort_all();
                                return;
                            }
                            // 通道已经没了：从名单划掉，这片没人负责了，主流程对账补上。
                            drop_chan(&mut s, &mut channels, &cs, &bell, chan_id);
                        }
                    }
                    _ => {} // 通道不在名单或名下无片：无可交付（通道即死的收口在 Exit 臂）
                }
            }
            SrcEv::Msg(RobotMsg::SpanStart { chan_id, in_flight }) => {
                if let Some(c) = chan_mut(&mut s, chan_id) {
                    c.state = ChanState::Busy;
                    c.in_flight = in_flight;
                    c.piece_at = None; // 新片开新账：这条通道在本片上的自身速率从首字节起算
                    c.piece_bytes = 0;
                }
                // 来源起跑基准：第一条通道开跑那一刻记下，据此计时 3s 记速度并说 ok。
                if s.run_at.is_none() {
                    s.run_at = Some(Instant::now());
                }
            }
            SrcEv::Msg(RobotMsg::Data { chan_id, n, in_flight, first }) => {
                s.note_data(n);
                if let Some(c) = chan_mut(&mut s, chan_id) {
                    c.done += n;
                    c.in_flight = in_flight;
                    c.piece_bytes += n;
                    if c.piece_at.is_none() {
                        c.piece_at = Some(Instant::now());
                    }
                }
                if first {
                    s.cool_until = None; // 新连接首次出货：恢复证据，提前解除冷却
                }
                // 探路胜者仲裁：任何通道的首帧记账消息先到机器人处谁胜（单线程按到达顺序判定，竞态消失）。
                // 切片要求 probe_won 已定，故 probe_won 为空必是探路期，非探路通道的首帧不可能出现在这之前。
                if first {
                    let won = {
                        let mut p = probe.lock().unwrap_or_else(|e| e.into_inner());
                        if p.probe_won.is_none() {
                            p.probe_won = Some(chan_id);
                            true
                        } else {
                            false
                        }
                    };
                    if won {
                        bell.notify_one();
                        (log)(&format!(
                            "[探路] 通道#{chan_id} {} 首字节胜出, 其余探路通道自毁",
                            s.label
                        ));
                    }
                }
            }
            SrcEv::Msg(RobotMsg::TailOrphan { chan_id, span }) => {
                // 通道子任务自主切尾：终点原子子任务已自改，这里只把名单里与尾段重叠的登记缩到尾段起点，
                // 再置孤儿交对账重派（防"尾段既被自主切又被对账切"的双派由 spans 缩减吸收——对账看到的尾段已无主）。
                if let Some(c) = chan_mut(&mut s, chan_id) {
                    for sp in &mut c.spans {
                        if sp.0 <= span.0 && span.0 < sp.1 {
                            sp.1 = span.0;
                        }
                    }
                    c.spans.retain(|sp| sp.1 > sp.0);
                }
                note_orphan(&cs, &bell);
            }
            SrcEv::Msg(RobotMsg::SpanDone { chan_id, t2_ms }) => {
                if let Some(ms) = t2_ms {
                    s.t2_ms = ms;
                }
                // 只划掉队首这一片：通道按派发顺序逐片跑，片完的永远是队首
                // （不能按起点找——探路片 [0,512K) 和首片 [0,…) 起点相同，会划错）。
                if let Some(c) = chan_mut(&mut s, chan_id) {
                    if !c.spans.is_empty() {
                        c.spans.remove(0);
                    }
                    c.state = ChanState::Idle;
                    c.in_flight = 0;
                }
                // 片完成钟：主流程醒来派片/对账。
                bell.notify_one();
            }
            SrcEv::Exit(Ok((chan_id, exit))) => match exit {
                ChanExit::DialFailed(reason) => {
                    if chan_id == chan0 {
                        // 首条通道拨号失败 = 来源从未建连：整来源下架（拨号责任在通道子任务后，与旧"机器人拨号失败即下架"同义）。
                        (log)(&format!("[建连] {label0} ❌ {reason}"));
                        channels.clear();
                        retire_source(&mut s);
                        note_orphan(&cs, &bell);
                        js.abort_all();
                        return;
                    }
                    // 扩容新拨没成：从名单划掉这条通道、记一笔坏连接；它领的片从此没人负责，主流程对账会补上，这里不用交。
                    let n = chan_mut(&mut s, chan_id).map_or(0, |c| c.spans.len());
                    s.cool_until = Some(Instant::now() + COOL_MS);
                    drop_chan(&mut s, &mut channels, &cs, &bell, chan_id);
                    (log)(&format!(
                        "[扩容] 通道#{chan_id} {label} ❌ {reason}, 摘除通道, {n} 片没了主"
                    ));
                }
                ChanExit::DownloadFailed(reason) => {
                    // 同来源还有别的通道出过货 = 只是这一条连接坏了：只摘它，来源留着（镜像随机给坏连接，整来源下架会把正在飞的好通道一起掐死）；
                    // 一个出货的都没有才整来源下架。两种都不交片：主流程对账自会补上没人负责的区间。
                    let solo = s.chans.iter().any(|c| c.id != chan_id && c.done > 0);
                    if solo {
                        drop_chan(&mut s, &mut channels, &cs, &bell, chan_id);
                        s.cool_until = Some(Instant::now() + COOL_MS);
                        (log)(&format!(
                            "[通道] 通道#{chan_id} {label} ❌ {reason}, 只摘这条连接"
                        ));
                    } else {
                        channels.clear();
                        retire_source(&mut s);
                        note_orphan(&cs, &bell);
                        (log)(&format!(
                            "[来源] {label} 通道#{chan_id} 片中断: {reason}, 来源下架"
                        ));
                        js.abort_all();
                        return;
                    }
                }
                ChanExit::Stopped => {
                    // 主动退场（探路败者自毁/切尾收工/被替换）：从名单划掉，什么都不用交。
                    drop_chan(&mut s, &mut channels, &cs, &bell, chan_id);
                }
            },
            SrcEv::Exit(Err(e)) => {
                // 通道子任务崩了：整来源下架（名单清空）。没人负责的区间主流程对账补上。
                channels.clear();
                retire_source(&mut s);
                note_orphan(&cs, &bell);
                (log)(&format!(
                    "[来源] {label} 通道任务异常: {e}, 来源下架"
                ));
                js.abort_all();
                return;
            }
            SrcEv::Tick => {
                // 只认取消/下架；探路收场统一断通道不断线程——所有来源线程陪跑到任务结束
                // （流式胜者的线程若退出会 abort 自己正在写盘的通道），run() 结束由 WorkerGuard 统一收。
                if cs.cancel.load(Ordering::Relaxed) || s.dying {
                    break;
                }
                let now = Instant::now();
                let busy = s.chans.iter().any(|c| c.state == ChanState::Busy);
                // 速度是活的：有通道在忙就按最近到货量刷新，留给全空闲时报（空闲不等于慢）。
                // 通道全没了但量到过速度史的（如探路败者：通道死得太快没赶上忙时测量）也留一次，
                // 否则速度恒 0，派发器永远不给这个来源派片。
                let live = s.live_speed(now);
                if busy && live > 0.0 {
                    s.speed = live;
                } else if s.speed == 0.0 && live > 0.0 {
                    s.speed = live;
                }
                // 起跑 3s 到点：量到可信速度对外说 ok（一次性日志，就绪状态不再被任何逻辑读取）。
                if !ready_logged && live > 0.0 {
                    let due = s
                        .run_at
                        .map(|at| now.duration_since(at) >= Duration::from_secs(3))
                        .unwrap_or(false);
                    if due {
                        ready_logged = true;
                        (log)(&format!("[就绪] {label} 起跑3s ok, 来源速度 {live:.3} B/ms"));
                    }
                }
            }
        }
    }
    js.abort_all();
}

#[cfg(test)]
#[path = "../../../tests/server/mitm/download_worker.rs"]
mod tests;
