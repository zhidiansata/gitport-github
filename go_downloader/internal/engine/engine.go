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

// requeue：片从在途摘掉、塞回队首（派发失败/无人接单共用）。
func (e *Engine) requeue(sp cache.Span) {
	for i, s := range e.dsp.inTransit {
		if s == sp {
			e.dsp.inTransit = append(e.dsp.inTransit[:i], e.dsp.inTransit[i+1:]...)
			break
		}
	}
	e.dsp.pending = append([]cache.Span{sp}, e.dsp.pending...)
}

// dispatchFree：待派队列按 ECT 竞标派给最快通道，返回是否真派出了一片。
// ect(空闲)=片÷速度+T2；ect(忙碌)=(片+在途)÷速度+T2；ect(新建)=片÷速度+T1+T2。
func (e *Engine) dispatchFree() bool {
	if e.cs.cancel.Load() || e.cs.streaming.Load() {
		return false
	}
	if len(e.dsp.pending) == 0 {
		return false
	}
	// 先弹后发：片在这一刻独占；派发途中记"有人负责"，免得对账重复回队。
	sp := e.dsp.pending[0]
	e.dsp.pending = e.dsp.pending[1:]
	e.dsp.inTransit = append(e.dsp.inTransit, sp)
	piece := sp.End - sp.Start
	reports := e.askRobots()

	type pickT struct {
		ect     float64
		robot   int
		chanID  uint64
		newChan bool
	}
	var best *pickT
	totalChans := 0
	for _, rep := range reports {
		if rep != nil {
			totalChans += len(rep.Chans)
		}
	}
	for i, rep := range reports {
		if rep == nil || rep.Dying || rep.Cooling {
			continue
		}
		if rep.Speed <= 0 {
			continue // 没速度的来源不参选
		}
		dialing := false
		for _, c := range rep.Chans {
			if c.State == chanDial {
				dialing = true
				break
			}
		}
		for _, c := range rep.Chans {
			var ect float64
			switch c.State {
			case chanDial:
				continue
			case chanIdle:
				if len(c.Spans) != 0 {
					continue
				}
				ect = float64(piece)/rep.Speed + float64(rep.T2ms)
			case chanBusy:
				if len(c.Spans) != 1 {
					continue
				}
				ect = (float64(piece)+float64(c.InFlight))/rep.Speed + float64(rep.T2ms)
			}
			if best == nil || ect < best.ect {
				best = &pickT{ect: ect, robot: i, chanID: c.ID}
			}
		}
		if !dialing && totalChans < maxK {
			ect := float64(piece)/rep.Speed + float64(rep.T1ms+rep.T2ms)
			if best == nil || ect < best.ect {
				best = &pickT{ect: ect, robot: i, newChan: true}
			}
		}
	}
	if best == nil {
		e.requeue(sp) // 没人能接：原样塞回队首，等下一轮
		return false
	}
	target := dispatchTarget{newChan: best.newChan, chanID: best.chanID}
	label := ""
	if reports[best.robot] != nil {
		label = reports[best.robot].Label
	}
	if best.newChan {
		e.agg.Event("扩容", fmt.Sprintf("片 [%d,%d) 新建通道 → %s", sp.Start, sp.End, label))
	} else {
		e.agg.Event("派发", fmt.Sprintf("片 [%d,%d) → %s 通道#%d", sp.Start, sp.End, label, best.chanID))
	}
	select {
	case e.robots[best.robot].msgs <- msgDispatch{sp: sp, target: target}:
		// 同一来源消息先进先出：机器人回下一条回执前必已把这片记进名单。
		for i, s := range e.dsp.inTransit {
			if s == sp {
				e.dsp.inTransit = append(e.dsp.inTransit[:i], e.dsp.inTransit[i+1:]...)
				break
			}
		}
		return true
	default:
		e.requeue(sp) // 机器人已退出/队满：片退回队首
		return false
	}
}

// sweepGaps：对账——覆盖表没盖住、又没人负责的区间，切成 ≤2MB 片塞回待派队列。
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

// accelerator：只切一轮——起跑 3 秒后全局再平衡：忙碌通道剩余 >2s 的切到只剩 0.9s，
// 切下的尾段按均分公式拆成尽量 ≤N 片（settings 的 accelThreads），按 ECT（含模拟在途）重派后退场。
func (e *Engine) accelerator(nMax int) {
	reports := e.askRobots()
	type cutPlan struct {
		robot         int
		chanID        uint64
		start, newEnd uint64
	}
	var plans []cutPlan
	for i, rep := range reports {
		if rep == nil || rep.Dying || rep.Speed <= 0 {
			continue
		}
		for _, c := range rep.Chans {
			if c.State != chanBusy || len(c.Spans) == 0 {
				continue
			}
			own := rep.Speed
			if c.OwnRate != nil {
				own = *c.OwnRate
			}
			if own <= 0 {
				continue
			}
			start, end := c.Spans[0].Start, c.Spans[0].End
			remainMS := float64(c.InFlight) / own
			if remainMS <= cutOverMS {
				continue
			}
			newEnd := cache.TheStore.CoveredRunEnd(start) + uint64(keepMS*own)
			if newEnd >= end {
				continue
			}
			if float64(end-newEnd) < cutMinMS*own {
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
	if nMax < 1 {
		nMax = 1
	}
	pieces := splitSpansEven(tails, nMax)
	if len(pieces) == 0 {
		return
	}
	e.agg.Event("加速器", fmt.Sprintf("切尾 %d 通道, 回收 %dB, 均分 %d 片重派", len(tails), reclaimed, len(pieces)))

	// 批次派发：一份快照逐片选目标，选中片计入该目标的模拟在途——一批片不全挤同一通道。
	sim := map[uint64]uint64{} // chanID → 模拟在途（通道号全局唯一）
	simNew := map[int]int{}    // robot → 模拟新建数
	dispatched := 0
	for _, piece := range pieces {
		length := piece.End - piece.Start
		type pickT struct {
			ect     float64
			robot   int
			chanID  uint64
			newChan bool
		}
		var best *pickT
		totalChans := 0
		for i, rep := range reports {
			if rep == nil || rep.Dying || rep.Cooling || rep.Speed <= 0 {
				continue
			}
			dialing := false
			for _, c := range rep.Chans {
				if c.State == chanDial {
					dialing = true
				}
				totalChans++
				inFlight := float64(c.InFlight) + float64(sim[c.ID])
				var ect float64
				switch c.State {
				case chanDial:
					continue
				case chanIdle:
					if len(c.Spans) != 0 {
						continue
					}
					ect = float64(length)/rep.Speed + float64(rep.T2ms)
				case chanBusy:
					if len(c.Spans) != 1 {
						continue
					}
					ect = (float64(length)+inFlight)/rep.Speed + float64(rep.T2ms)
				}
				if best == nil || ect < best.ect {
					best = &pickT{ect: ect, robot: i, chanID: c.ID}
				}
			}
			if !dialing && totalChans+simNew[i] < maxK {
				ect := float64(length)/rep.Speed + float64(rep.T1ms+rep.T2ms)
				if best == nil || ect < best.ect {
					best = &pickT{ect: ect, robot: i, newChan: true}
				}
			}
		}
		if best == nil {
			e.dsp.pending = append(e.dsp.pending, piece) // 没人能接：普通派发器下一拍接手
			continue
		}
		if best.newChan {
			simNew[best.robot]++
		} else {
			sim[best.chanID] += length
		}
		select {
		case e.robots[best.robot].msgs <- msgDispatch{sp: piece, target: dispatchTarget{newChan: best.newChan, chanID: best.chanID}}:
			dispatched++
		default:
			e.dsp.pending = append(e.dsp.pending, piece) // 机器人退出：片回队
		}
	}
	if dispatched > 0 {
		e.agg.Event("加速器", fmt.Sprintf("重派 %d 片", dispatched))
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
	accelDone := false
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
			e.agg.UpsertSource(rep.PanelKey, rep.Label, "", rep.Done, want, uint64(rep.Speed*1000), chans)
		}

		// 加速器（只切一轮）：起跑 3 秒后触发一次全局再平衡。
		if !streaming && !accelDone && time.Since(e.startedAt) >= accelTrigger {
			accelDone = true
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
			if len(e.dsp.pending) == 0 && (orphan || time.Since(lastSweep) >= sweepEvery) {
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
