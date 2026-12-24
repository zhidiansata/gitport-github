// 来源机器人（每来源一个 goroutine）：不拨号——建第 0 条空闲通道子任务（子任务自拨号），
// 就绪（DialOK）后交付主流程开局给的探路片（先建后给）；经营本来源全部通道：收派发指令、收记账、收退出统一收口。
// 状态线程私有（唯一写者是本 select 循环），被问才给快照。对齐 src/server/mitm/download/worker.rs。
package main

import (
	"fmt"
	"sync/atomic"
	"time"
)

// 来源速度的计时窗口。
const (
	speedWindow   = 2 * time.Second
	speedMinSpan  = 250 * time.Millisecond
	ownRateMin    = 1 * time.Second // 通道自身速率最短采信时长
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
	Spans      []spanT
	Done       uint64 // 累计下过
	Want       uint64 // 这轮分配到的总字节
	PieceAt    time.Time // 本片首字节到达时刻
	HasPiece   bool
	PieceBytes uint64 // 本片已写字节
	CurEnd     *atomic.Int64 // 通道自持终点（切尾命令直改，帧循环每帧读）
	Alive      *atomic.Bool  // 存活旗（旗倒自毁）
}

// ChanReport：单通道回执快照。
type ChanReport struct {
	ID       uint64
	State    ChanState
	InFlight uint64
	Spans    []spanT
	Want     uint64
	// OwnRate：这条通道在本片上的实际速率 B/ms（不足 1s 采信期 = nil）。
	OwnRate *float64
}

// RobotReport：机器人回执（被问时现查现回）。
type RobotReport struct {
	Label    string
	PanelKey string
	Dying    bool
	Done     uint64
	T1ms     int64
	T2ms     int64
	Speed    float64 // 来源级 B/ms
	Cooling  bool
	Chans    []ChanReport
}

// sourceKind：来源身份（镜像前缀/模板 + 原始 URL，或直连）。
type sourceKind struct {
	mirror   bool
	prefix   string
	template string
	origURL  string
	url      string
}

// initialURL：镜像拼 URL（模板支持 {mirror}/{url}/{url_noscheme}/{url_enc}，空模板前缀裸拼；
// owner/repo 等仓库占位符 v1 不支持——下载镜像用不上）。
func (k sourceKind) initialURL() string {
	if !k.mirror {
		return k.url
	}
	if k.template == "" {
		return k.prefix + "/" + k.origURL
	}
	fill := func(raw string) string {
		s := raw
		noscheme := k.origURL
		if i := indexScheme(noscheme); i >= 0 {
			noscheme = noscheme[i:]
		}
		s = replaceAll(s, "{url_enc}", urlEscape(k.origURL))
		s = replaceAll(s, "{url_noscheme}", noscheme)
		s = replaceAll(s, "{mirror}", k.prefix)
		s = replaceAll(s, "{url}", k.origURL)
		return s
	}
	return fill(k.template)
}

func indexScheme(u string) int {
	for _, p := range []string{"http://", "https://"} {
		if len(u) > len(p) && equalFoldASCII(u[:len(p)], p) {
			return len(p)
		}
	}
	return -1
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 32
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 32
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func replaceAll(s, old, new string) string {
	for {
		i := indexOf(s, old)
		if i < 0 {
			return s
		}
		s = s[:i] + new + s[i+len(old):]
	}
}

func indexOf(s, sub string) int {
	n := len(sub)
	if n == 0 {
		return 0
	}
	for i := 0; i+n <= len(s); i++ {
		if s[i:i+n] == sub {
			return i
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
	label       string
	panelKey    string
	done        uint64
	dying       bool
	t1ms        int64
	t2ms        int64
	speed       float64 // B/ms
	recent      []recentAt // (时刻, 字节) 计时窗口
	firstDataAt time.Time
	hasFirst    bool
	runAt       time.Time
	hasRun      bool
	coolUntil   time.Time
	cooling     bool
	chans       []*ChanStat
}

type recentAt struct {
	at time.Time
	n  uint64
}

// noteData：到货记账（本来源任一通道写一帧记一笔）。
func (s *robotState) noteData(n uint64) {
	now := time.Now()
	if !s.hasFirst {
		s.firstDataAt, s.hasFirst = now, true
	}
	s.recent = append(s.recent, recentAt{now, n})
	s.done += n
	keep := speedWindow + time.Second
	cut := 0
	for cut < len(s.recent) && now.Sub(s.recent[cut].at) > keep {
		cut++
	}
	if cut > 0 {
		s.recent = append(s.recent[:0], s.recent[cut:]...)
	}
}

// liveSpeed：来源级现速 (B/ms)：最近窗口到货字节 ÷ 跨度；跨度不足 250ms 记 0。
func (s *robotState) liveSpeed(now time.Time) float64 {
	if !s.hasFirst {
		return 0
	}
	span := now.Sub(s.firstDataAt)
	if span > speedWindow {
		span = speedWindow
	}
	if span < speedMinSpan {
		return 0
	}
	since := now.Add(-speedWindow)
	var bytes uint64
	for i := len(s.recent) - 1; i >= 0; i-- {
		if s.recent[i].at.Before(since) {
			break
		}
		bytes += s.recent[i].n
	}
	return float64(bytes) / (span.Seconds() * 1000)
}

// report：被问时现查快照。
func (s *robotState) report() RobotReport {
	now := time.Now()
	busy := false
	for _, c := range s.chans {
		if c.State == chanBusy {
			busy = true
			break
		}
	}
	speed := s.speed
	if busy {
		speed = s.liveSpeed(now)
	}
	rep := RobotReport{
		Label:    s.label,
		PanelKey: s.panelKey,
		Dying:    s.dying,
		Done:     s.done,
		T1ms:     s.t1ms,
		T2ms:     s.t2ms,
		Speed:    speed,
		Cooling:  s.cooling && now.Before(s.coolUntil),
	}
	for _, c := range s.chans {
		cr := ChanReport{ID: c.ID, State: c.State, InFlight: c.InFlight, Spans: append([]spanT(nil), c.Spans...), Want: c.Want}
		if c.HasPiece {
			if span := now.Sub(c.PieceAt); span >= ownRateMin {
				r := float64(c.PieceBytes) / (span.Seconds() * 1000)
				cr.OwnRate = &r
			}
		}
		rep.Chans = append(rep.Chans, cr)
	}
	return rep
}

// ---- 消息 ----

type robotMsg interface{ isRobotMsg() }

type msgDispatch struct {
	sp     spanT
	target dispatchTarget
}

type dispatchTarget struct {
	newChan bool
	chanID  uint64
}

type msgProbe struct{ reply chan RobotReport }

type msgCutTail struct {
	chanID       uint64
	start, newEnd uint64
	reply        chan []spanT // nil = 没切到
}

type msgDialOK struct {
	chanID   uint64
	t1ms     int64
	endpoint string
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

type msgTailOrphan struct {
	chanID uint64
	sp     spanT
}

func (msgDispatch) isRobotMsg()   {}
func (msgProbe) isRobotMsg()      {}
func (msgCutTail) isRobotMsg()    {}
func (msgDialOK) isRobotMsg()     {}
func (msgSpanStart) isRobotMsg()  {}
func (msgData) isRobotMsg()       {}
func (msgSpanDone) isRobotMsg()   {}
func (msgTailOrphan) isRobotMsg() {}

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
	id   uint64
	exit chanExit
}

// chanHandle：机器人名单里的通道发送口（先建后给：建时不发片，DialOK 后交付）。
type chanHandle struct {
	id   uint64
	jobs chan spanJob
	open bool
}

// chanEnv：通道子任务共享件（每通道引用同一份）。
type chanEnv struct {
	cs        *cancelState
	probe     *probeState
	agg       *Agg
	svcAddr   string              // 主程序下载通道服务（DLT1）
	isContent func(string) bool   // host 是否 content 域（TLS SNI 分流）
	saveDir   string
	robotTx   chan<- robotMsg
}

// robot：一个来源的机器人。
type robot struct {
	label0   string
	baseURL  string
	kind     sourceKind
	env      *chanEnv
	bell     chan struct{}
	msgs     chan robotMsg
	results  chan chanResult
	done     chan struct{} // 机器人退出时关闭（alive 计数与面板移除由主流程在 run 侧统计）
	st       robotState
	channels []chanHandle
	chan0    uint64
	chan0Set bool
	probeHanded bool
	connectLogged bool
	readyLogged bool
	agg      *Agg
}

var chanSeq atomic.Uint64

// spawnRobot：起一个来源机器人（第 0 通道在此建立，探路片就绪后交付）。
func spawnRobot(label0 string, kind sourceKind, saveDir string, cs *cancelState, probe *probeState,
	agg *Agg, svcAddr string, isContent func(string) bool, bell chan struct{}) *robot {
	r := &robot{
		label0:  label0,
		baseURL: kind.initialURL(),
		kind:    kind,
		bell:    bell,
		msgs:    make(chan robotMsg, 4096),
		results: make(chan chanResult, 256),
		done:    make(chan struct{}),
		agg:     agg,
		env: &chanEnv{
			cs: cs, probe: probe, agg: agg, svcAddr: svcAddr, isContent: isContent,
			saveDir: saveDir,
			robotTx: nil, // 下面补
		},
	}
	r.st.label, r.st.panelKey = label0, label0
	r.env.robotTx = r.msgs

	// 不拨号：直接建第 0 条空闲通道子任务（子任务自拨号）。探路片先记进名单（只占名单不进 want 账）。
	id := chanSeq.Add(1)
	r.chan0, r.chan0Set = id, true
	curEnd, alive := newChanAtoms()
	r.st.chans = append(r.st.chans, &ChanStat{
		ID: id, State: chanDial, Spans: []spanT{{0, probeLen}},
		CurEnd: curEnd, Alive: alive,
	})
	h := chanHandle{id: id, jobs: make(chan spanJob, 16), open: true}
	r.channels = append(r.channels, h)
	env := *r.env
	env.robotTx = r.msgs
	go channelTask(chanParams{
		id: id, baseURL: r.baseURL, jobs: h.jobs, curEnd: curEnd, alive: alive,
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

// noteOrphan：有通道退场/被切——置孤儿旗 + 敲钟，主流程立刻对账。
func (r *robot) noteOrphan() {
	r.env.cs.orphanFlag.Store(true)
	select {
	case r.bell <- struct{}{}:
	default:
	}
}

// dropChan：摘除通道（名单划掉 + 存活旗清零 + 敲对账钟）。
func (r *robot) dropChan(id uint64) {
	for i := range r.channels {
		if r.channels[i].id == id && r.channels[i].open {
			close(r.channels[i].jobs)
			r.channels[i].open = false
		}
	}
	if c := r.chanByID(id); c != nil {
		c.Alive.Store(false)
	}
	for i, c := range r.st.chans {
		if c.ID == id {
			r.st.chans = append(r.st.chans[:i], r.st.chans[i+1:]...)
			break
		}
	}
	r.noteOrphan()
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

// retireSource：来源下架（名单清空，片不交——对账自会补没人负责的区间）。
func (r *robot) retireSource() {
	r.st.dying = true
	for _, c := range r.st.chans {
		c.Alive.Store(false)
	}
	r.st.chans = nil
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
		m.reply <- r.st.report()

	case msgCutTail:
		var tail []spanT
		if c := r.chanByID(m.chanID); c != nil {
			for i := range c.Spans {
				if c.Spans[i].Start == m.start {
					oldEnd := c.Spans[i].End
					if m.newEnd > m.start && m.newEnd < oldEnd {
						c.Spans[i].End = m.newEnd
						if c.CurEnd != nil {
							c.CurEnd.Store(int64(m.newEnd))
						}
						covered := theStore.coveredRunEnd(m.start)
						tailStart := m.newEnd
						if covered > tailStart {
							tailStart = covered
						}
						if tailStart < oldEnd {
							tail = append(tail, spanT{tailStart, oldEnd})
						}
					}
					break
				}
			}
		}
		m.reply <- tail

	case msgDispatch:
		if m.target.newChan {
			id := chanSeq.Add(1)
			accepted := !stopped(r.env.cs) && !r.st.dying
			for _, c := range r.st.chans {
				if c.State == chanDial {
					accepted = false // 同来源同时只许一条在建连接
					break
				}
			}
			if !accepted {
				r.noteOrphan() // 拒单：片成孤儿，主流程对账回队
			} else {
				length := m.sp.End - m.sp.Start
				curEnd, alive := newChanAtoms()
				r.st.chans = append(r.st.chans, &ChanStat{
					ID: id, State: chanDial, InFlight: length,
					Spans: []spanT{m.sp}, Want: length, CurEnd: curEnd, Alive: alive,
				})
				h := chanHandle{id: id, jobs: make(chan spanJob, 16), open: true}
				r.channels = append(r.channels, h)
				env := *r.env
				env.robotTx = r.msgs
				// 先建后给：只建空闲子任务（子任务自拨号），片等它报就绪（DialOK）再交付。
				go channelTask(chanParams{
					id: id, baseURL: r.baseURL, jobs: h.jobs, curEnd: curEnd, alive: alive,
					env: &env, results: r.results, label: r.st.label,
				})
				r.agg.Event("扩容", fmt.Sprintf("通道#%d %s 拨号中", id, r.st.label))
			}
		} else {
			// 转发给已有通道：登记到手（排第 2 片）再交付。
			c := r.chanByID(m.target.chanID)
			added := c != nil && !stopped(r.env.cs) && !r.st.dying &&
				c.State != chanDial && len(c.Spans) < 2
			if added {
				length := m.sp.End - m.sp.Start
				c.Want += length
				c.Spans = append(c.Spans, m.sp)
				if c.State == chanIdle {
					c.State = chanBusy
					c.InFlight = length
				}
				if !r.sendJob(m.target.chanID, spanJob{sp: m.sp}) {
					// 通道已经没了：从名单划掉，这片没人负责了，主流程对账补上。
					if c := r.chanByID(m.target.chanID); c != nil {
						c.Spans = removeSpan(c.Spans, m.sp)
					}
					r.dropChan(m.target.chanID)
				}
			} else {
				r.noteOrphan()
			}
		}

	case msgDialOK:
		r.st.t1ms = m.t1ms
		if c := r.chanByID(m.chanID); c != nil {
			c.State = chanIdle
		}
		// 建连日志 + 面板名带端点：每来源一次（首条通道就绪时）。
		if !r.connectLogged {
			r.connectLogged = true
			if r.label0 == "直连" {
				r.st.label = "直连 " + m.endpoint
			}
			r.agg.Event("建连", fmt.Sprintf("%s ✅h2 %s", r.label0, m.endpoint))
		}
		// 先建后给：通道就绪才交付名下首片；第 0 通道交付的是主流程开局给的探路片。
		isProbe := r.chan0Set && m.chanID == r.chan0 && !r.probeHanded
		if isProbe {
			r.probeHanded = true
		}
		var sp spanT
		has := false
		if c := r.chanByID(m.chanID); c != nil && len(c.Spans) > 0 {
			sp, has = c.Spans[0], true
		}
		if has {
			if !r.sendJob(m.chanID, spanJob{sp: sp, probe: isProbe}) {
				if isProbe {
					r.agg.Event("来源", fmt.Sprintf("%s 探路片发送失败, 来源下架", r.st.label))
					r.retireSource()
					return false
				}
				r.dropChan(m.chanID)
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
		r.bellNotify() // 片完成钟：主流程醒来派片/对账

	case msgTailOrphan:
		// 通道子任务自主切尾：名单里与尾段重叠的登记缩到尾段起点，再置孤儿交对账重派。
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
		}
		r.noteOrphan()
	}
	return true
}

// removeSpan：从名单里划掉指定片。
func removeSpan(spans []spanT, sp spanT) []spanT {
	for i := range spans {
		if spans[i] == sp {
			return append(spans[:i], spans[i+1:]...)
		}
	}
	return spans
}

// handleExit：通道退出收口；返回 false = 机器人退场。
func (r *robot) handleExit(res chanResult) bool {
	switch res.exit.kind {
	case exitDialFailed:
		if r.chan0Set && res.id == r.chan0 {
			// 首条通道拨号失败 = 来源从未建连：整来源下架。
			r.agg.Event("建连", fmt.Sprintf("%s ❌ %s", r.label0, res.exit.reason))
			r.retireSource()
			r.noteOrphan()
			return false
		}
		n := 0
		if c := r.chanByID(res.id); c != nil {
			n = len(c.Spans)
		}
		r.st.cooling, r.st.coolUntil = true, time.Now().Add(cool)
		r.dropChan(res.id)
		r.agg.Event("扩容", fmt.Sprintf("通道#%d %s ❌ %s, 摘除通道, %d 片没了主", res.id, r.st.label, res.exit.reason, n))

	case exitDownloadFailed:
		// 同来源还有别的通道出过货 = 只是这条连接坏了：只摘它，来源留着。
		solo := false
		for _, c := range r.st.chans {
			if c.ID != res.id && c.Done > 0 {
				solo = true
				break
			}
		}
		if solo {
			r.dropChan(res.id)
			r.st.cooling, r.st.coolUntil = true, time.Now().Add(cool)
			r.agg.Event("通道", fmt.Sprintf("通道#%d %s ❌ %s, 只摘这条连接", res.id, r.st.label, res.exit.reason))
		} else {
			r.retireSource()
			r.noteOrphan()
			r.agg.Event("来源", fmt.Sprintf("%s 通道#%d 片中断: %s, 来源下架", r.st.label, res.id, res.exit.reason))
			return false
		}

	case exitStopped:
		// 主动退场（探路败者自毁/切尾收工/收摊）：从名单划掉，什么都不用交。
		r.dropChan(res.id)
	}
	return true
}

// handleTick：200ms 一拍——速度刷新 + 退场判定 + 起跑3s ok 日志；返回 false = 机器人退场。
func (r *robot) handleTick() bool {
	if r.env.cs.cancel.Load() || r.st.dying {
		return false
	}
	now := time.Now()
	busy := false
	for _, c := range r.st.chans {
		if c.State == chanBusy {
			busy = true
			break
		}
	}
	live := r.st.liveSpeed(now)
	if (busy && live > 0) || (r.st.speed == 0 && live > 0) {
		r.st.speed = live
	}
	// 起跑 3s 到点：量到可信速度对外说 ok（一次性日志）。
	if !r.readyLogged && live > 0 && r.st.hasRun && now.Sub(r.st.runAt) >= 3*time.Second {
		r.readyLogged = true
		r.agg.Event("就绪", fmt.Sprintf("%s 起跑3s ok, 来源速度 %.3f B/ms", r.st.label, live))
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
