// 来源机器人（每来源一个 goroutine）：只建一条常驻 h2 通道子任务（子任务自拨号），
// 就绪（DialOK）后交付探路流；之后每收到派片指令就在该通道上新开一个流子任务。
// 状态线程私有（唯一写者是本 select 循环），被问才给快照。
package engine

import (
	"fmt"
	"go_downloader/internal/cache"
	"go_downloader/internal/status"
	"go_downloader/internal/transport"
	"strings"
	"sync/atomic"
	"time"
)

// ChanState：通道状态。
type ChanState int

const (
	chanDial ChanState = iota // 待拨（派发器选中新建）
	chanIdle                  // 待机：连接健在，等任务
	chanBusy                  // 在途：正在跑片
)

func (s ChanState) String() string {
	switch s {
	case chanDial:
		return "dial"
	case chanIdle:
		return "idle"
	default:
		return "busy"
	}
}

// ChanStat：通道档案（机器人自攥；派发器/加速器只通过回执看快照）。
type ChanStat struct {
	ID         uint64
	State      ChanState
	InFlight   uint64 // 当前片剩余
	Spans      []cache.Span
	Done       uint64    // 累计下过
	Want       uint64    // 这轮分配到的总字节
	PieceAt    time.Time // 本片首字节到达时刻
	HasPiece   bool
	PieceBytes uint64        // 本片已写字节
	Trace      *trace        // 本通道终身轨迹
	Cooldown   time.Time     // 切尾后短暂不接新片
	CurEnd     *atomic.Int64 // 通道自持终点（切尾命令直改，帧循环每帧读）
	Alive      *atomic.Bool  // 存活旗（旗倒自毁）
	StartedAt  time.Time     // 建流时刻（切尾最小存活期判定）
}

// ChanReport：单通道回执快照。
type ChanReport struct {
	ID       uint64
	State    ChanState
	InFlight uint64
	Spans    []cache.Span
	Want     uint64
	// Trace：这条通道的终身轨迹（形态分段与投影）。
	Trace     *trace
	Cooldown  time.Time
	StartedAt time.Time
}

// RobotReport：机器人回执（被问时现查现回）。
type RobotReport struct {
	Label    string
	PanelKey string
	Dying    bool
	Ready    bool // 本来源的唯一常驻 h2 通道已就绪
	Done     uint64
	T1ms     int64
	T2ms     int64
	Cooling  bool
	Chans    []ChanReport
}

// sourceKind：来源身份（镜像前缀/模板 + 原始 URL）。
type sourceKind struct {
	prefix   string
	template string
	origURL  string
}

// initialURL：镜像拼 URL（模板支持 {mirror}/{url}/{url_noscheme}/{url_enc}，空模板前缀裸拼；
// owner/repo 等仓库占位符 v1 不支持——下载镜像用不上）。
func (k sourceKind) initialURL() string {
	if k.template == "" {
		return k.prefix + "/" + k.origURL
	}
	fill := func(raw string) string {
		s := raw
		noscheme := k.origURL
		if i := indexScheme(noscheme); i >= 0 {
			noscheme = noscheme[i:]
		}
		s = strings.ReplaceAll(s, "{url_enc}", urlEscape(k.origURL))
		s = strings.ReplaceAll(s, "{url_noscheme}", noscheme)
		s = strings.ReplaceAll(s, "{mirror}", k.prefix)
		s = strings.ReplaceAll(s, "{url}", k.origURL)
		return s
	}
	return fill(k.template)
}

func indexScheme(u string) int {
	for _, p := range []string{"http://", "https://"} {
		if len(u) > len(p) && strings.EqualFold(u[:len(p)], p) {
			return len(p)
		}
	}
	return -1
}

func urlEscape(s string) string {
	const hex = "0123456789ABCDEF"
	out := make([]byte, 0, len(s)*3)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || c == '/' {
			out = append(out, c)
		} else {
			out = append(out, '%', hex[c>>4], hex[c&0xF])
		}
	}
	return string(out)
}

// robotState：机器人私有状态。
type robotState struct {
	label     string
	panelKey  string
	done      uint64
	dying     bool
	t1ms      int64
	t2ms      int64
	runAt     time.Time
	hasRun    bool
	coolUntil time.Time
	cooling   bool
	chans     []*ChanStat
}

// noteData：到货记账。
func (s *robotState) noteData(n uint64) {
	s.done += n
}

// report：被问时现查快照。
func (s *robotState) report() RobotReport {
	now := time.Now()
	rep := RobotReport{
		Label:    s.label,
		PanelKey: s.panelKey,
		Dying:    s.dying,
		Done:     s.done,
		T1ms:     s.t1ms,
		T2ms:     s.t2ms,
		Cooling:  s.cooling && now.Before(s.coolUntil),
	}
	for _, c := range s.chans {
		cr := ChanReport{ID: c.ID, State: c.State, InFlight: c.InFlight, Spans: append([]cache.Span(nil), c.Spans...), Want: c.Want, Cooldown: c.Cooldown, StartedAt: c.StartedAt}
		cr.Trace = c.Trace
		rep.Chans = append(rep.Chans, cr)
	}
	return rep
}

// ---- 消息 ----

type robotMsg interface{ isRobotMsg() }

type msgDispatch struct {
	sp     cache.Span
	target dispatchTarget
}

type dispatchTarget struct {
	newChan bool
	chanID  uint64
}

type msgProbe struct{ reply chan RobotReport }

type msgCutTail struct {
	chanID        uint64
	start, newEnd uint64
	ack           chan struct{} // 仅作处理同步，尾段走直交回队通道
}

type msgDialOK struct {
	chanID uint64
	t1ms   int64
}

type msgSpanStart struct {
	chanID   uint64
	inFlight uint64
}

type msgData struct {
	chanID   uint64
	n        uint64
	inFlight uint64
	first    bool
}

type msgSpanDone struct {
	chanID uint64
	t2ms   int64 // -1 = 无
}

type msgSelfCut struct {
	chanID uint64
	sp     cache.Span
}

func (msgDispatch) isRobotMsg()  {}
func (msgProbe) isRobotMsg()     {}
func (msgCutTail) isRobotMsg()   {}
func (msgDialOK) isRobotMsg()    {}
func (msgSpanStart) isRobotMsg() {}
func (msgData) isRobotMsg()      {}
func (msgSpanDone) isRobotMsg()  {}
func (msgSelfCut) isRobotMsg()   {}

// chanExit / chanResult：通道子任务退出。
type exitKind int

const (
	exitDialFailed exitKind = iota
	exitDownloadFailed
	exitStopped
)

type chanExit struct {
	kind   exitKind
	reason string
}

type chanResult struct {
	id       uint64
	exit     chanExit
	fromChan bool // true = 常驻通道退场；false = 单流退场
}

// chanHandle：机器人名单里的通道发送口（先建后给：建时不发片，DialOK 后交付）。
type chanHandle struct {
	id   uint64
	jobs chan spanJob
	open bool
}

// chanEnv：通道子任务共享件（每通道引用同一份）。
type chanEnv struct {
	cs      *cancelState
	probe   *probeState
	agg     *status.Agg
	saveDir string
	robotTx chan<- robotMsg
}

// robot：一个来源的机器人。
type robot struct {
	label0        string
	baseURL       string
	env           *chanEnv
	bell          chan struct{}
	msgs          chan robotMsg
	results       chan chanResult
	done          chan struct{} // 机器人退出时关闭（alive 计数与面板移除由主流程在 run 侧统计）
	st            robotState
	channels      []chanHandle
	chan0         uint64 // 本来源唯一常驻 h2 通道号
	channelReady  bool
	probeStreamID uint64
	probeHanded   bool
	connectLogged bool
	readyLogged   bool
	agg           *status.Agg
}

var chanSeq atomic.Uint64

// spawnRobot：起一个来源机器人（第 0 通道在此建立，探路片就绪后交付）。
func spawnRobot(label0 string, kind sourceKind, saveDir string, cs *cancelState, probe *probeState,
	agg *status.Agg, bell chan struct{}) *robot {
	r := &robot{
		label0:  label0,
		baseURL: kind.initialURL(),
		bell:    bell,
		msgs:    make(chan robotMsg, 4096),
		results: make(chan chanResult, 256),
		done:    make(chan struct{}),
		agg:     agg,
		env: &chanEnv{
			cs: cs, probe: probe, agg: agg,
			saveDir: saveDir,
			robotTx: nil, // 下面补
		},
	}
	r.st.label, r.st.panelKey = label0, label0
	r.env.robotTx = r.msgs

	// 每个来源只建一条常驻 h2 通道子任务；探路流先登记进名单，DialOK 后交付。
	id := chanSeq.Add(1)
	r.chan0 = id
	curEnd, alive := newChanAtoms()
	tr := newTrace()
	r.st.chans = append(r.st.chans, &ChanStat{
		ID: id, State: chanDial, Spans: []cache.Span{{Start: 0, End: transport.ProbeLen}},
		CurEnd: curEnd, Alive: alive, Trace: tr, StartedAt: time.Now(),
	})
	r.probeStreamID = id
	h := chanHandle{id: id, jobs: make(chan spanJob, 64), open: true}
	r.channels = append(r.channels, h)
	env := *r.env
	env.robotTx = r.msgs
	go channelTask(channelParams{
		id: id, baseURL: r.baseURL, jobs: h.jobs,
		env: &env, results: r.results, label: label0,
	})
	return r
}

func newChanAtoms() (*atomic.Int64, *atomic.Bool) {
	alive := &atomic.Bool{}
	alive.Store(true) // 存活旗立起（对齐 Rust ChanStat::new 的 AtomicBool::new(true)——漏了它通道出生即自判已死）
	return &atomic.Int64{}, alive
}

// chanByID：按通道号定位档案。
func (r *robot) chanByID(id uint64) *ChanStat {
	for _, c := range r.st.chans {
		if c.ID == id {
			return c
		}
	}
	return nil
}

// handleByID：按通道号定位发送口。
func (r *robot) handleByID(id uint64) *chanHandle {
	for i := range r.channels {
		if r.channels[i].id == id && r.channels[i].open {
			return &r.channels[i]
		}
	}
	return nil
}

// giveBack：把不再负责的未完成区间直接交回主流程待派队列（绝对位置写幂等，重叠无害）。
func (r *robot) giveBack(sp cache.Span) {
	if sp.End <= sp.Start {
		return
	}
	r.env.cs.requeue <- sp
	select {
	case r.bell <- struct{}{}:
	default:
	}
}

func (r *robot) giveBackAll(spans []cache.Span) {
	for _, sp := range spans {
		r.giveBack(sp)
	}
}

// dropStream：摘除一条流档案（不关通道，通道继续复用开新流）。
func (r *robot) dropStream(id uint64) {
	if c := r.chanByID(id); c != nil {
		c.Alive.Store(false)
	}
	for i, c := range r.st.chans {
		if c.ID == id {
			r.st.chans = append(r.st.chans[:i], r.st.chans[i+1:]...)
			break
		}
	}
}

// closeAllChannels：机器人收摊——全部通道发送口关闭（通道自然退场）。
func (r *robot) closeAllChannels() {
	for i := range r.channels {
		if r.channels[i].open {
			close(r.channels[i].jobs)
			r.channels[i].open = false
		}
	}
	r.channels = nil
}

// retireSource：来源下架（名单清空，手上区间直接交回待派队列）。
func (r *robot) retireSource() {
	r.st.dying = true
	for _, c := range r.st.chans {
		c.Alive.Store(false)
		r.giveBackAll(c.Spans)
	}
	r.st.chans = nil
	r.closeAllChannels()
}

// sendJob：交付一片给通道（jobs 关闭 = 通道已死 → false）。
func (r *robot) sendJob(id uint64, job spanJob) bool {
	h := r.handleByID(id)
	if h == nil {
		return false
	}
	h.jobs <- job // handle.open 时 close 不会发生（close 只在本循环），不会 panic
	return true
}

// runLoop：机器人主循环（退出即销活计数 + 面板移除 + 关全部通道）。
func (r *robot) runLoop() {
	defer close(r.done)
	defer func() {
		r.env.cs.aliveWorkers.Add(-1)
		r.agg.RemoveSource(r.st.panelKey)
	}()
	defer r.closeAllChannels()
	ticker := time.NewTicker(mainTick)
	defer ticker.Stop()
	for {
		select {
		case m, ok := <-r.msgs:
			if !ok {
				return
			}
			if !r.handleMsg(m) {
				return
			}
		case res := <-r.results:
			if !r.handleExit(res) {
				return
			}
		case <-ticker.C:
			if !r.handleTick() {
				return
			}
		}
	}
}

// handleMsg：处理一条消息；返回 false = 机器人退场。
func (r *robot) handleMsg(m robotMsg) bool {
	switch m := m.(type) {
	case msgProbe:
		rep := r.st.report()
		rep.Ready = r.channelReady
		m.reply <- rep

	case msgCutTail:
		if c := r.chanByID(m.chanID); c != nil {
			for i := range c.Spans {
				if c.Spans[i].Start == m.start {
					oldEnd := c.Spans[i].End
					if m.newEnd > m.start && m.newEnd < oldEnd {
						c.Spans[i].End = m.newEnd
						if c.CurEnd != nil {
							c.CurEnd.Store(int64(m.newEnd))
						}
						covered := cache.TheStore.CoveredRunEnd(m.start)
						tailStart := m.newEnd
						if covered > tailStart {
							tailStart = covered
						}
						r.giveBack(cache.Span{Start: tailStart, End: oldEnd})
					}
					break
				}
			}
		}
		if m.ack != nil {
			close(m.ack)
		}

	case msgDispatch:
		// 通道已就绪才开新流；每个来源只有一条常驻 h2，并发靠流。
		if !r.channelReady || stopped(r.env.cs) || r.st.dying {
			r.giveBack(m.sp)
			break
		}
		sid := chanSeq.Add(1)
		length := m.sp.End - m.sp.Start
		curEnd, alive := newChanAtoms()
		tr := newTrace()
		r.st.chans = append(r.st.chans, &ChanStat{
			ID: sid, State: chanBusy, InFlight: length,
			Spans: []cache.Span{m.sp}, Want: length, CurEnd: curEnd, Alive: alive, Trace: tr,
			StartedAt: time.Now(),
		})
		if !r.sendJob(r.chan0, spanJob{sp: m.sp, id: sid, curEnd: curEnd, alive: alive, trace: tr}) {
			if c := r.chanByID(sid); c != nil {
				c.Spans = removeSpan(c.Spans, m.sp)
			}
			r.dropStream(sid)
			r.giveBack(m.sp)
		}

	case msgDialOK:
		r.channelReady = true
		r.st.t1ms = m.t1ms
		if !r.connectLogged {
			r.connectLogged = true
			r.agg.Event("建连", fmt.Sprintf("%s ✅h2", r.label0))
		}
		// 先建后给：通道就绪才交付探路流。
		if c := r.chanByID(r.probeStreamID); c != nil && len(c.Spans) > 0 {
			r.probeHanded = true
			if !r.sendJob(r.chan0, spanJob{
				sp: c.Spans[0], probe: true, id: c.ID, curEnd: c.CurEnd, alive: c.Alive, trace: c.Trace,
			}) {
				r.agg.Event("来源", fmt.Sprintf("%s 探路流发送失败, 来源下架", r.st.label))
				r.retireSource()
				return false
			}
		}

	case msgSpanStart:
		if c := r.chanByID(m.chanID); c != nil {
			c.State = chanBusy
			c.InFlight = m.inFlight
			c.HasPiece = false // 新片开新账：本片自身速率从首字节起算
			c.PieceBytes = 0
		}
		if !r.st.hasRun {
			r.st.runAt, r.st.hasRun = time.Now(), true
		}

	case msgData:
		r.st.noteData(m.n)
		if c := r.chanByID(m.chanID); c != nil {
			c.Done += m.n
			c.InFlight = m.inFlight
			c.PieceBytes += m.n
			if !c.HasPiece {
				c.PieceAt, c.HasPiece = time.Now(), true
			}
		}
		if m.first {
			r.st.cooling = false // 新连接首次出货：提前解除冷却
			// 探路胜者仲裁：任何通道首帧先到者胜（单循环按到达序，竞态消失）。
			if w, ok := r.env.probe.claimWin(m.chanID); ok {
				r.bellNotify()
				r.agg.Event("探路", fmt.Sprintf("通道#%d %s 首字节胜出, 其余探路通道自毁", m.chanID, r.st.label))
				_ = w
			}
		}

	case msgSpanDone:
		if m.t2ms >= 0 {
			r.st.t2ms = m.t2ms
		}
		// 只划掉队首这一片（不能按起点找——探路片和首片起点相同会划错）。
		if c := r.chanByID(m.chanID); c != nil {
			if len(c.Spans) > 0 {
				c.Spans = c.Spans[1:]
			}
			c.State = chanIdle
			c.InFlight = 0
		}
		r.bellNotify() // 片完成钟：主流程醒来派片

	case msgSelfCut:
		// 通道子任务自主切尾：名单缩到尾段起点，尾段直交主流程回队。
		if c := r.chanByID(m.chanID); c != nil {
			for i := range c.Spans {
				if c.Spans[i].Start <= m.sp.Start && m.sp.Start < c.Spans[i].End {
					c.Spans[i].End = m.sp.Start
				}
			}
			out := c.Spans[:0]
			for _, sp := range c.Spans {
				if sp.End > sp.Start {
					out = append(out, sp)
				}
			}
			c.Spans = out
			c.Cooldown = time.Now().Add(3 * time.Second) // 刚降速切尾：短暂不接新片
		}
		r.giveBack(m.sp)
	}
	return true
}

// removeSpan：从名单里划掉指定片。
func removeSpan(spans []cache.Span, sp cache.Span) []cache.Span {
	for i := range spans {
		if spans[i] == sp {
			return append(spans[:i], spans[i+1:]...)
		}
	}
	return spans
}

// handleExit：通道退出收口；返回 false = 机器人退场。
func (r *robot) handleExit(res chanResult) bool {
	// 通道子任务自身退场（拨号失败 = 整来源下架；正常收摊 = 来源已退）。
	if res.fromChan {
		if res.exit.kind == exitDialFailed {
			r.agg.Event("建连", fmt.Sprintf("%s ❌ %s", r.label0, res.exit.reason))
			r.retireSource()
		} else {
			for _, c := range r.st.chans {
				r.giveBackAll(c.Spans)
			}
		}
		return false
	}
	switch res.exit.kind {
	case exitDownloadFailed:
		// 单通道多流：一条流失败只摘这条流，通道和其他流照常；手上区间直交回队。
		if c := r.chanByID(res.id); c != nil {
			r.giveBackAll(c.Spans)
		}
		r.dropStream(res.id)
		r.agg.Event("流", fmt.Sprintf("流#%d %s ❌ %s, 只摘这条流", res.id, r.st.label, res.exit.reason))
	case exitStopped:
		// 流正常收工（探路败者/切尾收工）：只摘流，通道不动；未上报完成的区间直交回队。
		if res.id != r.probeStreamID {
			if c := r.chanByID(res.id); c != nil {
				r.giveBackAll(c.Spans)
			}
		}
		r.dropStream(res.id)
	}
	return true
}

// handleTick：200ms 一拍——速度刷新 + 退场判定 + 起跑3s ok 日志；返回 false = 机器人退场。
func (r *robot) handleTick() bool {
	if r.env.cs.cancel.Load() || r.st.dying {
		return false
	}
	now := time.Now()
	// 起跑 3s 到点：有通道轨迹成形即对外说 ok（一次性日志）。
	if !r.readyLogged && r.st.hasRun && now.Sub(r.st.runAt) >= 3*time.Second {
		for _, c := range r.st.chans {
			if c.Trace != nil {
				if _, reliable := c.Trace.shape(now); reliable {
					r.readyLogged = true
					r.agg.Event("就绪", fmt.Sprintf("%s 起跑3s ok, 轨迹已成形", r.st.label))
					break
				}
			}
		}
	}
	return true
}

// bellNotify：敲主流程的钟（非阻塞，钟只是唤醒信号）。
func (r *robot) bellNotify() {
	select {
	case r.bell <- struct{}{}:
	default:
	}
}
