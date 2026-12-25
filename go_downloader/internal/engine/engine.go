// 主流程 run：事件驱动循环——探路/切片/派发器/加速器/对账/收尾。
// 机器人只经消息被中转；派发器、加速器、对账只在这里。对齐 src/server/mitm/download/mod.rs。
package engine

import (
	"errors"
	"fmt"
	"go_downloader/internal/cache"
	"go_downloader/internal/status"
	"go_downloader/internal/transport"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// Engine：一次下载任务的全部编排态。
type Engine struct {
	url          string
	saveDir      string
	exeDir       string
	accelThreads int
	agg          *status.Agg
	cs           *cancelState
	probe        *probeState
	bell         chan struct{}
	robots       []*robot
	dsp          DispatchState
	startedAt    time.Time
}

// Mirror：settings.json 的自定义镜像（On 缺省视为启用）。
type Mirror struct {
	URL      string
	Template string
	On       bool
	Invalid  bool
}

// New：按镜像表构造一次下载任务；无可用镜像时返回 nil（主程序据此报错退出）。
func New(url, saveDir, exeDir string, accel int, mirrors []Mirror, agg *status.Agg) *Engine {
	sources := collectSources(url, mirrors)
	if len(sources) == 0 {
		return nil
	}
	if accel <= 0 {
		accel = defaultMaxStreams
	}
	cs := &cancelState{}
	cs.aliveWorkers.Store(int64(len(sources)))
	probe := &probeState{}
	bell := make(chan struct{}, 1)
	eng := &Engine{
		url: url, saveDir: saveDir, exeDir: exeDir, accelThreads: accel,
		agg: agg, cs: cs, probe: probe, bell: bell,
	}
	for _, s := range sources {
		eng.robots = append(eng.robots, spawnRobot(s.label, s.kind, saveDir, cs, probe, agg, bell))
	}
	return eng
}

// Cancel：中断当前任务（Ctrl+C）。
func (e *Engine) Cancel() {
	e.cs.cancel.Store(true)
	e.bellNotify()
}

// SourceCount：参与下载的镜像来源数。
func (e *Engine) SourceCount() int { return len(e.robots) }

func (e *Engine) bellNotify() {
	select {
	case e.bell <- struct{}{}:
	default:
	}
}

// probeTotal：探路定案的总长（未定案 = 0）。
func (e *Engine) probeTotal() uint64 {
	e.probe.mu.Lock()
	defer e.probe.mu.Unlock()
	if !e.probe.hasTotal {
		return 0
	}
	return e.probe.total
}

// askRobots：问一圈机器人拿第一手状态；超时/退出的当不存在。
func (e *Engine) askRobots() []*RobotReport {
	out := make([]*RobotReport, len(e.robots))
	type pair struct {
		i   int
		rep *RobotReport
	}
	ch := make(chan pair, len(e.robots))
	live := 0
	for i, r := range e.robots {
		reply := make(chan RobotReport, 1)
		select {
		case r.msgs <- msgProbe{reply: reply}:
			live++
			go func(i int, reply chan RobotReport) {
				select {
				case rep := <-reply:
					ch <- pair{i, &rep}
				case <-time.After(askTimeout):
				}
			}(i, reply)
		default:
			// 队列满：这轮当不存在。
		}
	}
	for k := 0; k < live; k++ {
		select {
		case p := <-ch:
			out[p.i] = p.rep
		case <-time.After(askTimeout):
			return out
		}
	}
	return out
}

// removeTransit：片已从在途转交机器人接管，不再占在途名单（缺口由机器人 Spans 与对账管）。
func (e *Engine) removeTransit(sp cache.Span) {
	for i, s := range e.dsp.inTransit {
		if s == sp {
			e.dsp.inTransit = append(e.dsp.inTransit[:i], e.dsp.inTransit[i+1:]...)
			return
		}
	}
}

// requeue：片从在途摘掉、塞回队首（派发失败/无人接单共用）。
func (e *Engine) requeue(sp cache.Span) {
	e.removeTransit(sp)
	e.dsp.pending = append([]cache.Span{sp}, e.dsp.pending...)
}

// newStreamECT：在来源已有的常驻 h2 上新开一个流的 ECT 与资格。
// 借用同源现存流中最优的经验分布做基准；无 T1（通道已在），只加 T2 与流数惩罚。
func newStreamECT(rep *RobotReport, piece uint64, now time.Time, extraStreams int) (float64, bool) {
	if !rep.Ready || len(rep.Chans)+extraStreams >= maxStreamsPerSource {
		return 0, false
	}
	var refMS float64
	hasRef := false
	for _, c := range rep.Chans {
		if c.Trace == nil || c.State != chanBusy {
			continue // 空闲流的静默是正常等活，不代表通道卡死
		}
		if c.Trace.silence(now) > c.Trace.dynamicStallBudget(frameStall) {
			return 0, false // 同源在途流卡死：禁开新流
		}
		ms, ok := c.Trace.projectMS(piece, now)
		if !ok {
			return 0, false // 同源在途流停滞：禁开新流
		}
		if !hasRef || ms < refMS {
			refMS, hasRef = ms, true
		}
	}
	base := float64(piece) / neutralBPerMS
	if hasRef {
		base = refMS
	}
	return base + float64(rep.T2ms) + float64(len(rep.Chans)+extraStreams)*200, true
}

type pickT struct {
	ect     float64
	robot   int
	chanID  uint64
	newChan bool // true = 在该来源常驻 h2 上新开一个流
}

// pickDispatchTarget：按各流经验分布 ECT 选出最优目标（现有流或新开流）。
// maxStreams 为 settings 的在途流上限；待机流可直接接片，不算占槽。
func pickDispatchTarget(reports []*RobotReport, now time.Time, piece uint64, maxStreams int,
	sim map[uint64]uint64, simNew map[int]int) *pickT {
	var best *pickT
	totalStreams := 0
	for _, rep := range reports {
		if rep == nil {
			continue
		}
		for _, c := range rep.Chans {
			if c.State == chanBusy {
				totalStreams++
			}
		}
	}
	for i, rep := range reports {
		if rep == nil || rep.Dying {
			continue
		}
		for _, c := range rep.Chans {
			if c.Trace == nil || now.Before(c.Cooldown) {
				continue
			}
			var need uint64
			switch c.State {
			case chanIdle:
				if len(c.Spans) != 0 {
					continue
				}
				need = piece
			case chanBusy:
				if len(c.Spans) != 1 {
					continue
				}
				if c.Trace.silence(now) > c.Trace.dynamicStallBudget(frameStall) {
					continue
				}
				need = piece + c.InFlight + sim[c.ID]
			default:
				continue
			}
			ect, ok := c.Trace.projectMS(need, now)
			if !ok {
				// 空闲流静默是正常等活，不该被判死；给中性兜底让它随时能接新片。
				if c.State != chanIdle {
					continue
				}
				ect = float64(need)/neutralBPerMS + c.Trace.silence(now).Seconds()*1000
			}
			ect += float64(rep.T2ms)
			if best == nil || ect < best.ect {
				best = &pickT{ect: ect, robot: i, chanID: c.ID}
			}
		}
		if totalStreams+simNew[i] < maxStreams {
			if ect, allowed := newStreamECT(rep, piece, now, simNew[i]); allowed {
				if best == nil || ect < best.ect {
					best = &pickT{ect: ect, robot: i, newChan: true}
				}
			}
		}
	}
	return best
}

// dispatchFree：待派队列按流经验分布 ECT 竞标派给预计最早完工的流。
func (e *Engine) dispatchFree() bool {
	if e.cs.cancel.Load() || e.cs.streaming.Load() || len(e.dsp.pending) == 0 {
		return false
	}
	sp := e.dsp.pending[0]
	e.dsp.pending = e.dsp.pending[1:]
	e.dsp.inTransit = append(e.dsp.inTransit, sp)
	piece := sp.End - sp.Start
	best := pickDispatchTarget(e.askRobots(), time.Now(), piece, e.accelThreads, nil, nil)
	if best == nil {
		e.requeue(sp) // 没人能接：原样塞回队首，等下一轮
		return false
	}
	target := dispatchTarget{newChan: best.newChan, chanID: best.chanID}
	label := ""
	if rep := e.robots[best.robot]; rep != nil {
		label = rep.label0
	}
	if best.newChan {
		e.agg.Event("扩容", fmt.Sprintf("片 [%d,%d) 新建流 → %s", sp.Start, sp.End, label))
	} else {
		e.agg.Event("派发", fmt.Sprintf("片 [%d,%d) → %s 开新流(参考流#%d)", sp.Start, sp.End, label, best.chanID))
	}
	select {
	case e.robots[best.robot].msgs <- msgDispatch{sp: sp, target: target}:
		e.removeTransit(sp) // 机器人已接管，在途名单不再占它
		return true
	default:
		e.requeue(sp)
		return false
	}
}

// 这是唯一的"回队"途径：通道退场/被切/来源下架都不交片，这里补。
func (e *Engine) sweepGaps(reports []*RobotReport) int {
	gaps := cache.TheStore.Gaps()
	if len(gaps) == 0 {
		return 0
	}
	owned := make([]cache.Span, 0, len(e.dsp.pending)+len(e.dsp.inTransit))
	owned = append(owned, e.dsp.pending...)
	owned = append(owned, e.dsp.inTransit...)
	for _, rep := range reports {
		if rep == nil {
			continue
		}
		for _, c := range rep.Chans {
			owned = append(owned, c.Spans...)
		}
	}
	var pieces []cache.Span
	for _, g := range unowned(gaps, owned) {
		pieces = append(pieces, splitSpan(g, sweepPiece)...)
	}
	if len(pieces) == 0 {
		return 0
	}
	e.dsp.pending = append(e.dsp.pending, pieces...)
	e.bellNotify()
	return len(pieces)
}

// accelerator：周期性全局再平衡（每 1s）——按各通道轨迹投影的预计完工时刻对比，
// 慢通道比最快通道晚超 2s 就按快通道节奏水平截断，切下的尾段按投影 ECT 重派。
// nMax = settings 的在途流上限，未给值时兜底 defaultMaxStreams。
func (e *Engine) accelerator(nMax int) {
	if nMax <= 0 {
		nMax = defaultMaxStreams
	}
	reports := e.askRobots()
	now := time.Now()
	type cutPlan struct {
		robot         int
		chanID        uint64
		start, newEnd uint64
	}
	var plans []cutPlan
	fastest := float64(1 << 62)
	// 先找全场最快通道的预计在途完工时刻。
	for _, rep := range reports {
		if rep == nil || rep.Dying || !rep.Ready {
			continue
		}
		for _, c := range rep.Chans {
			if c.State != chanBusy || c.Trace == nil || len(c.Spans) == 0 {
				continue
			}
			if c.Trace.silence(now) > c.Trace.dynamicStallBudget(frameStall) {
				continue
			}
			if ms, ok := c.Trace.projectMS(c.InFlight, now); ok && ms < fastest {
				fastest = ms
			}
		}
	}
	for i, rep := range reports {
		if rep == nil || rep.Dying {
			continue
		}
		for _, c := range rep.Chans {
			if c.State != chanBusy || c.Trace == nil || len(c.Spans) == 0 || now.Before(c.Cooldown) {
				continue
			}
			start, end := c.Spans[0].Start, c.Spans[0].End
			covered := cache.TheStore.CoveredRunEnd(start)
			stalled := c.Trace.silence(now) > c.Trace.dynamicStallBudget(frameStall)
			remainMS, ok := c.Trace.projectMS(c.InFlight, now)
			if !stalled && ok {
				// 健康通道：比全场最快晚超 2s 才切尾
				if remainMS <= cutOverMS || fastest > remainMS || remainMS-fastest < cutOverMS {
					continue
				}
			}
			var newEnd uint64
			if stalled || !ok {
				// 停滞通道：只保留已落盘部分，未落盘尾巴全切重派给快源，不等 2s 硬火警。
				newEnd = covered
				if newEnd <= start {
					newEnd = start + 1 // msgCutTail 要求 newEnd > start
				}
			} else {
				keep, kok := c.Trace.capacityIn(keepMS, now)
				if !kok || keep == 0 {
					continue
				}
				newEnd = covered + keep
				minCut, _ := c.Trace.capacityIn(cutMinMS, now)
				if uint64(end-newEnd) < minCut/2 {
					continue
				}
			}
			if newEnd >= end {
				continue
			}
			plans = append(plans, cutPlan{robot: i, chanID: c.ID, start: start, newEnd: newEnd})
		}
	}
	if len(plans) == 0 {
		return
	}
	// 统一执行切尾，并行收确认回执（尾段起点按已落盘位置校准）。
	waits := make([]chan []cache.Span, 0, len(plans))
	for _, p := range plans {
		reply := make(chan []cache.Span, 1)
		select {
		case e.robots[p.robot].msgs <- msgCutTail{
			chanID: p.chanID, start: p.start, newEnd: p.newEnd, reply: reply,
		}:
			waits = append(waits, reply)
		default:
		}
	}
	var tails []cache.Span
	for _, rx := range waits {
		select {
		case t := <-rx:
			tails = append(tails, t...)
		case <-time.After(askTimeout):
			// 回执超时的尾段不进重派——悬空部分由对账兜底。
		}
	}
	if len(tails) == 0 {
		return
	}
	sort.Slice(tails, func(i, j int) bool { return tails[i].Start < tails[j].Start })
	reclaimed := uint64(0)
	for _, t := range tails {
		reclaimed += t.End - t.Start
	}
	sim := map[uint64]uint64{} // 流号 → 模拟在途
	simNew := map[int]int{}    // robot → 模拟新建流数
	dispatched := 0
	leftover := 0
	for _, tail := range tails {
		rem := tail
		for rem.End > rem.Start {
			bidLen := rem.End - rem.Start
			if bidLen > 8<<20 {
				bidLen = 8 << 20
			}
			best := pickDispatchTarget(reports, now, bidLen, nMax, sim, simNew)
			if best == nil {
				e.dsp.pending = append(e.dsp.pending, rem)
				leftover++
				break
			}
			// 按接盘流的容量现切现派（512KB~8MB，不跨原尾段断点）。
			capBytes := bidLen
			if !best.newChan && best.robot < len(reports) && reports[best.robot] != nil {
				for _, c := range reports[best.robot].Chans {
					if c.ID == best.chanID && c.Trace != nil {
						if v, ok := c.Trace.capacityIn(1000, now); ok && v > 0 {
							capBytes = v
						}
						break
					}
				}
			}
			if capBytes < 512<<10 {
				capBytes = 512 << 10
			}
			if capBytes > 8<<20 {
				capBytes = 8 << 20
			}
			if capBytes > rem.End-rem.Start {
				capBytes = rem.End - rem.Start
			}
			piece := cache.Span{Start: rem.Start, End: rem.Start + capBytes}
			rem.Start = piece.End
			if best.newChan {
				simNew[best.robot]++
			} else {
				sim[best.chanID] += capBytes
			}
			select {
			case e.robots[best.robot].msgs <- msgDispatch{sp: piece, target: dispatchTarget{newChan: best.newChan, chanID: best.chanID}}:
				dispatched++
			default:
				e.dsp.pending = append(e.dsp.pending, piece)
				leftover++
			}
		}
	}
	e.agg.Event("加速器", fmt.Sprintf("切尾 %d 流, 回收 %dB, 按容量现切重派 %d 片", len(tails), reclaimed, dispatched))
	if leftover > 0 {
		e.bellNotify()
	}
}

// sourceEntry：来源清单一条。
type sourceEntry struct {
	label string
	kind  sourceKind
}

// collectSources：纯镜像模式——只收 settings 里 on 且未标废的镜像，不走直连。
func collectSources(url string, mirrors []Mirror) []sourceEntry {
	var out []sourceEntry
	for _, w := range mirrors {
		if w.On && !w.Invalid {
			out = append(out, sourceEntry{
				label: transport.HostOf(w.URL),
				kind:  sourceKind{prefix: w.URL, template: w.Template, origURL: url},
			})
		}
	}
	return out
}

// run：编排入口——采样任务 + 主循环。
func (e *Engine) Run() error {
	status.DoneBytes.Store(0)
	e.startedAt = time.Now()
	samplerStop := make(chan struct{})
	defer close(samplerStop)
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		var prev uint64
		at := time.Now()
		for {
			select {
			case <-samplerStop:
				return
			case nowAt := <-ticker.C:
				now := status.DoneBytes.Load()
				elapsed := nowAt.Sub(at).Seconds()
				if elapsed < 0.001 {
					elapsed = 0.001
				}
				speed := uint64(float64(now-prev) / elapsed)
				prev, at = now, nowAt
				totalElapsed := time.Since(e.startedAt).Seconds()
				avg := uint64(0)
				if totalElapsed > 0.001 {
					avg = uint64(float64(now) / totalElapsed)
				}
				e.agg.Progress(now, e.probeTotal(), speed, avg, time.Since(e.startedAt))
			}
		}
	}()
	return e.mainLoop()
}

// mainLoop：主循环（切片/派发/对账/收尾判定）。
func (e *Engine) mainLoop() error {
	// 清旧残留：新任务清掉上一任务的落盘状态；任务退出封存并删整个临时文件夹。
	cache.TheStore.Begin(filepath.Join(e.exeDir, ".cache", "tmp"))
	defer func() {
		dir := cache.TmpDir()
		cache.TheStore.Seal()
		_ = os.RemoveAll(dir)
	}()

	e.agg.SetMeta(e.url, transport.FileNameOf(e.url))
	e.agg.Stage("探测大小")

	// 全量上板：所有来源先标"建连中"。
	for _, r := range e.robots {
		e.agg.UpsertSource(r.label0, r.label0, "建连中", 0, 0, 0, nil)
	}
	for _, r := range e.robots {
		go r.runLoop()
	}

	ticker := time.NewTicker(mainTick)
	defer ticker.Stop()
	lastDone := uint64(0)
	lastProgressAt := time.Now()
	lastSweep := time.Now()
	lastAccel := e.startedAt
	for {
		select {
		case <-ticker.C:
		case <-e.bell:
		}
		if e.cs.cancel.Load() {
			e.agg.Cancelled()
			return nil
		}
		streaming := e.cs.streaming.Load()
		if !streaming {
			// 切片：总长定案 + 胜者已产生就切，不等探路片收满。
			if !e.dsp.spansReady {
				e.probe.mu.Lock()
				fire := e.probe.hasTotal && e.probe.probeWon != 0
				var total, head uint64
				if fire {
					total, head = e.probe.total, e.probe.headLen
				}
				e.probe.mu.Unlock()
				if fire {
					alive := int(e.cs.aliveWorkers.Load())
					spans := planSpansWithHead(total, alive, head)
					e.dsp.spansReady = true
					e.agg.Event("下载器", fmt.Sprintf("总 %dB, %d 个存活来源按来源数均分 %d 片, 每来源直领一片", total, alive, len(spans)))
					// 每存活来源直领一片（新建通道）：探测只管拿总长，速度各源开工实测。
					for i, r := range e.robots {
						if i >= len(spans) {
							break
						}
						select {
						case r.msgs <- msgDispatch{sp: spans[i], target: dispatchTarget{newChan: true}}:
						default:
							e.dsp.pending = append(e.dsp.pending, spans[i])
						}
					}
					for i := len(e.robots); i < len(spans); i++ {
						e.dsp.pending = append(e.dsp.pending, spans[i])
					}
				}
			}
			// 派发器：连续派到没得派。
			for e.dispatchFree() {
			}
		}
		reports := e.askRobots()
		e.probe.mu.Lock()
		streamDone, streamError := e.probe.streamDone, e.probe.streamError
		e.probe.mu.Unlock()
		total := e.probeTotal()
		alive := int(e.cs.aliveWorkers.Load())

		// 面板明细：拿到 report 的来源按稳定键更新；dying 的跳过（已下架）。
		for _, rep := range reports {
			if rep == nil || rep.Dying {
				continue
			}
			want := uint64(0)
			for _, c := range rep.Chans {
				want += c.Want
			}
			var chans []status.ChanView
			for _, c := range rep.Chans {
				cv := status.ChanView{ID: c.ID, State: c.State.String(), InFlight: c.InFlight}
				if len(c.Spans) > 0 {
					cv.Span = c.Spans[0]
				}
				chans = append(chans, cv)
			}
			e.agg.UpsertSource(rep.PanelKey, rep.Label, "", rep.Done, want, 0, chans)
		}

		// 加速器（周期性）：起跑 3 秒后每 2.5s 再平衡一次。
		if !streaming && time.Since(e.startedAt) >= accelTrigger && time.Since(lastAccel) >= accelInterval {
			lastAccel = time.Now()
			e.accelerator(e.accelThreads)
		}

		if streaming {
			if streamDone {
				if streamError != "" {
					return errors.New(streamError)
				}
				e.agg.Progress(status.DoneBytes.Load(), e.probeTotal(), 0, 0, time.Since(e.startedAt))
				e.agg.Finish("")
				return nil
			}
		} else if e.dsp.spansReady && total > 0 {
			if cache.TheStore.IsComplete() {
				break
			}
			orphan := e.cs.orphanFlag.Swap(false)
			if orphan || time.Since(lastSweep) >= sweepEvery {
				lastSweep = time.Now()
				if n := e.sweepGaps(reports); n > 0 {
					e.agg.Event("对账", fmt.Sprintf("%d 片没人负责, 已塞回待派队列", n))
				}
			}
		}
		done := status.DoneBytes.Load()
		if done > lastDone {
			lastDone = done
			lastProgressAt = time.Now()
		}
		if alive == 0 && !streaming {
			return fmt.Errorf("所有来源退出, 进度停在 %d/%dB", done, total)
		}
		if time.Since(lastProgressAt) >= noProgressTo {
			e.cs.cancel.Store(true)
			return fmt.Errorf("长时间无进展（落盘停在 %dB）", done)
		}
	}

	// 收尾：必须已盖满；把临时文件放到目标位置。
	e.probe.mu.Lock()
	name := e.probe.name
	e.probe.mu.Unlock()
	total := e.probeTotal()
	// 定局前把最终账喂进汇总（采样器 100ms 一拍，秒完的任务赶不上最后一拍）。
	e.agg.Progress(status.DoneBytes.Load(), total, 0, 0, time.Since(e.startedAt))
	full, err := targetPathNamedOrURL(e.saveDir, e.url, name)
	if err != nil {
		return err
	}
	written, err := cache.TheStore.Finish(full)
	if err != nil {
		return err
	}
	e.agg.Event("收尾", fmt.Sprintf("完成: %s (%dB)", full, written))
	e.agg.Finish("")
	return nil
}
