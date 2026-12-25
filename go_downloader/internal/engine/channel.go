// 通道子任务（每通道一个 goroutine）：建立即自拨号、报就绪（DialOK）后领片（先建后给）；
// 一条常驻 h2 连接收区间逐帧写盘；跟跳、切尾识别、通道轨迹形态、自保切尾都在这一侧。
// 对齐 src/server/mitm/download/channel.rs。
package engine

import (
	"context"
	"errors"
	"fmt"
	"go_downloader/internal/cache"
	"go_downloader/internal/status"
	"go_downloader/internal/transport"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/http2"
)

// 预算常量（对齐 channel.rs）。
const (
	probeFrameBudget = 12 * time.Second // 探测等首帧
	frameBudget      = 30 * time.Second // 下载读单帧兜底（流式）
	frameStall       = 2 * time.Second  // 传输期硬火警：单帧 2s 没到 = 通道坏
	ttfbBudget       = 3 * time.Second  // 首帧爬坡预算
	maxHops          = 6                // 跟跳上限
	probeHeadBudget  = 30 * time.Second // 探路响应头预算（大仓打包慢）
)

// spanJob：交给流子任务的一片活儿（每流自带轨迹与存活旗；probe = 探路片）。
type spanJob struct {
	sp     cache.Span
	probe  bool
	id     uint64
	curEnd *atomic.Int64
	alive  *atomic.Bool
	trace  *trace
}

// channelParams：通道子任务入参——每来源只建一条常驻 h2，开放复用函数按流起子任务。
type channelParams struct {
	id      uint64
	baseURL string
	jobs    chan spanJob
	env     *chanEnv
	results chan<- chanResult
	label   string
}

// streamParams：流子任务入参（原通道子任务基座降一级：一片一流，独立轨迹/写盘/自保）。
type streamParams struct {
	id      uint64
	baseURL string
	curEnd  *atomic.Int64
	alive   *atomic.Bool
	trace   *trace
	env     *chanEnv
	results chan<- chanResult
	label   string
}

// sharedURL：通道内共享的当前 URL（跟跳时统一更新，读写加锁）。
type sharedURL struct {
	mu  sync.Mutex
	val string
}

func (u *sharedURL) get() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.val
}

func (u *sharedURL) set(s string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.val = s
}

// cancelState：取消/流式/存活计数/直交回队通道（原子，热路径无锁）。
type cancelState struct {
	cancel       atomic.Bool
	streaming    atomic.Bool
	aliveWorkers atomic.Int64
	requeue      chan cache.Span // 退场/切尾的未完成区间直交主流程回队
}

func stopped(cs *cancelState) bool {
	return cs.cancel.Load() || cs.streaming.Load()
}

// probeState：探路态（探路通道写、主流程读）。
type probeState struct {
	mu          sync.Mutex
	probeWon    uint64 // 胜出通道号（0 = 未定）
	total       uint64 // 探大小定案的总长（0 = 未定案）
	hasTotal    bool
	name        string
	headLen     uint64
	streamDone  bool
	streamError string
}

// claimWin：首帧仲裁——没人登记过就登记并返回 true。
func (p *probeState) claimWin(chanID uint64) (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.probeWon == 0 {
		p.probeWon = chanID
		return chanID, true
	}
	return p.probeWon, false
}

// wonBy：胜者是否已产生且不是我。
func (p *probeState) wonByOther(chanID uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.probeWon != 0 && p.probeWon != chanID
}

func (p *probeState) settledTotal() *uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.hasTotal {
		return nil
	}
	t := p.total
	return &t
}

// channelTask：通道子任务——每来源一条常驻 h2，拨好报就绪（DialOK），
// 之后只做一件事：每收到一个流任务就地起一个流子任务，通道本身不退场。
func channelTask(p channelParams) {
	host := transport.HostOf(p.baseURL)
	t1 := time.Now()
	conn, err := transport.DialTunnel(host)
	if err != nil {
		p.results <- chanResult{id: p.id, fromChan: true, exit: chanExit{exitDialFailed, fmt.Sprintf("建连失败: %v", err)}}
		return
	}
	if stopped(p.env.cs) {
		_ = conn.Close()
		p.results <- chanResult{id: p.id, fromChan: true, exit: chanExit{exitStopped, ""}}
		return
	}
	t1ms := time.Since(t1).Milliseconds()
	cc, err := transport.NewConn(conn)
	if err != nil {
		p.results <- chanResult{id: p.id, fromChan: true, exit: chanExit{exitDialFailed, err.Error()}}
		return
	}
	defer cc.Close()
	p.env.robotTx <- msgDialOK{chanID: p.id, t1ms: t1ms}
	p.env.agg.Event("通道", fmt.Sprintf("通道#%d %s ✅h2", p.id, p.label))

	u := &sharedURL{val: p.baseURL}
	for job := range p.jobs {
		go streamTask(job, cc, u, p)
	}
	p.results <- chanResult{id: p.id, fromChan: true, exit: chanExit{exitStopped, ""}}
}

// streamTask：流子任务——在通道的常驻 h2 上开一个独立流，跑完一片就退场，
// 不关通道、不影响其他流；切尾只掐本流（RST_STREAM），通道留着继续开新流。
func streamTask(job spanJob, shared *transport.Conn, u *sharedURL, ch channelParams) {
	p := streamParams{
		id: job.id, baseURL: ch.baseURL, curEnd: job.curEnd, alive: job.alive,
		trace: job.trace, env: ch.env, results: ch.results, label: ch.label,
	}
	// 流本地连接副本：默认与通道共享同一条 h2；跟跳换 host 时只换本流，不动共享连接。
	cc := *shared
	defer func() {
		if cc.H2() != shared.H2() {
			cc.Close()
		}
	}()
	start, end := job.sp.Start, job.sp.End
	p.curEnd.Store(int64(end))
	if stopped(p.env.cs) || !p.alive.Load() {
		p.results <- chanResult{id: p.id, fromChan: false, exit: chanExit{exitStopped, ""}}
		return
	}
	p.env.robotTx <- msgSpanStart{chanID: p.id, inFlight: end - start}
	t2, err := downloadSpan(p, &cc, u, start, end, job.probe)
	if err != nil {
		if err.Error() == "取消" {
			p.results <- chanResult{id: p.id, fromChan: false, exit: chanExit{exitStopped, ""}}
			return
		}
		p.results <- chanResult{id: p.id, fromChan: false, exit: chanExit{exitDownloadFailed, err.Error()}}
		return
	}
	// 探路片收场：流式胜者与败者退场；分段胜者收满后留下接着干。
	if job.probe {
		if p.env.cs.streaming.Load() || p.env.probe.wonByOther(p.id) {
			p.results <- chanResult{id: p.id, fromChan: false, exit: chanExit{exitStopped, ""}}
			return
		}
		p.env.agg.Event("探路", fmt.Sprintf("%s 流#%d 探路片收满 %dB 落盘", p.label, p.id, end))
	}
	// 切尾收工：只掐本流，通道保持活着。
	filledTo := uint64(p.curEnd.Load())
	if !job.probe && filledTo < end {
		p.env.agg.Event("来源", fmt.Sprintf("%s 流#%d 切尾片收工[%d,%d), 只掐本流", p.label, p.id, start, filledTo))
		p.env.robotTx <- msgSpanDone{chanID: p.id, t2ms: t2}
		p.results <- chanResult{id: p.id, fromChan: false, exit: chanExit{exitStopped, ""}}
		return
	}
	p.env.robotTx <- msgSpanDone{chanID: p.id, t2ms: t2}
	p.env.agg.Event("来源", fmt.Sprintf("%s 流#%d 片完成 [%d,%d)", p.label, p.id, start, end))
}

// doRoundTripBudget：限时发一个 h2 请求拿响应头（超时只放弃本次等待，流在收到后照常读）。
func doRoundTripBudget(cc *http2.ClientConn, req *http.Request, budget time.Duration) (*http.Response, error) {
	type headRes struct {
		resp *http.Response
		err  error
	}
	ch := make(chan headRes, 1)
	go func() {
		resp, err := cc.RoundTrip(req)
		ch <- headRes{resp, err}
	}()
	select {
	case r := <-ch:
		return r.resp, r.err
	case <-time.After(budget):
		return nil, errors.New("响应预算超时")
	}
}

// downloadSpan：在通道的常驻 h2 连接上跑一片：续传校正 → 跟跳 → 探路分流/206 确认 → 逐帧写盘。
// 返回 (T2 首帧爬坡 ms, 错误)。
func downloadSpan(p streamParams, cc *transport.Conn, u *sharedURL, start, end uint64, probe bool) (int64, error) {
	spanCtx, cancelSpan := context.WithCancel(context.Background())
	defer cancelSpan()
	// 续传点：这片起点往后覆盖表连续盖到了哪（探路片恒从头下）。整片已盖住直接完成。
	have := uint64(0)
	if !probe {
		have = cache.TheStore.HaveFrom(start, end)
	}
	written := have
	if start+written >= end {
		return -1, nil
	}
	if have > 0 {
		// 续传片一上来校正在途为真实剩余（加速器按在途算 ECT 和切尾量）。
		p.env.robotTx <- msgSpanStart{chanID: p.id, inFlight: end - (start + written)}
	}
	headBudget := headBudgetConst
	if probe {
		headBudget = probeHeadBudget
	}
	var resp *http.Response
	hops := 0
	for {
		if hops >= maxHops {
			return -1, errors.New("跟跳次数超限")
		}
		hops++
		req, err := transport.NewRangeReq(spanCtx, u.get(), start+written, end-1)
		if err != nil {
			return -1, fmt.Errorf("请求构造失败: %w", err)
		}
		r, err := doRoundTripBudget(cc.H2(), req, headBudget)
		if err != nil {
			return -1, fmt.Errorf("取响应头失败: %v", err)
		}
		if r.StatusCode >= 300 && r.StatusCode < 400 {
			loc := r.Header.Get("Location")
			if loc == "" {
				r.Body.Close()
				return -1, transport.ErrRedirectWithoutLocation
			}
			newURL := transport.ResolveLocation(u.get(), loc)
			p.env.agg.Event("片路", fmt.Sprintf("跳转 %s → %s", transport.HostOf(u.get()), transport.HostOf(newURL)))
			u.set(newURL)  // 新址写回通道，下一片不再重复跟跳
			r.Body.Close() // 跳转响应体不读
			// h2 连接按 host 绑定：跟跳换 host = 换腿重拨（新隧道新流）。
			if err := cc.DialLeg(transport.HostOf(newURL)); err != nil {
				return -1, fmt.Errorf("跟跳建连失败: %v", err)
			}
			continue
		}
		resp = r
		break
	}
	// 206 区间响应带 Content-Encoding 直接拒收：Range 按压缩字节切（实测 Content-Range
	// 总长是压缩后尺寸，解码后短于总长会卡死），分片解码后也无法拼回原文，换源即可。
	if resp.StatusCode == http.StatusPartialContent && transport.HasContentEncoding(resp) {
		resp.Body.Close()
		return -1, errors.New("206 区间响应带 Content-Encoding（Range 落在压缩流上）")
	}

	// 探路响应头处理（探路片专享）：先分流再校验——200（不支持 Range）走流式，206 校验起点。
	if probe {
		if !transport.Usable(resp) {
			resp.Body.Close()
			return -1, fmt.Errorf("探路: 非文件响应 %d", resp.StatusCode)
		}
		total := transport.TotalOf(resp)
		name := transport.DispositionName(resp.Header)
		if resp.StatusCode == http.StatusOK {
			// 200：不支持 Range，切流式单源下载。CAS 抢流式名额，抢输的自毁。
			if !p.env.cs.streaming.CompareAndSwap(false, true) {
				resp.Body.Close()
				p.env.agg.Event("探路", fmt.Sprintf("通道#%d %s 已有流式胜者, 自毁", p.id, p.label))
				return -1, nil
			}
			{
				p.env.probe.mu.Lock()
				if total > 0 {
					p.env.probe.total, p.env.probe.hasTotal = total, true
				}
				p.env.probe.name = name
				p.env.probe.mu.Unlock()
			}
			totalStr := "未知"
			if total > 0 {
				totalStr = fmt.Sprintf("%dB", total)
			}
			p.env.agg.Event("探路", fmt.Sprintf("通道#%d %s 不支持 Range (200), 切换流式单源下载 (总长 %s)", p.id, p.label, totalStr))
			// 首帧到手交仲裁，余下流式写到底。
			head, err := readFirstFrame(resp.Body, probeFrameBudget)
			if err != nil {
				resp.Body.Close()
				p.env.probe.mu.Lock()
				p.env.probe.streamDone, p.env.probe.streamError = true, fmt.Sprintf("探测首帧: %v", err)
				p.env.probe.mu.Unlock()
				return -1, nil // 流式收场由 probeState 交主流程，不算通道失败
			}
			p.env.robotTx <- msgData{chanID: p.id, n: uint64(len(head)), first: true}
			streamBody, derr := transport.DecodeBody(resp)
			if derr != nil {
				resp.Body.Close()
				p.env.probe.mu.Lock()
				p.env.probe.streamDone, p.env.probe.streamError = true, fmt.Sprintf("解码响应体失败: %v", derr)
				p.env.probe.mu.Unlock()
				return -1, nil
			}
			outcome := streamToFile(p, streamBody, head, total, name)
			resp.Body.Close()
			p.env.probe.mu.Lock()
			p.env.probe.streamDone = true
			if outcome.err != nil {
				p.env.probe.streamError = outcome.err.Error()
			}
			p.env.probe.mu.Unlock()
			return -1, nil
		}
		// 206：起点必须等于请求起点、总长须与已定案一致。
		if err := transport.CheckRangeStart(resp, start+written, p.env.probe.settledTotal()); err != nil {
			resp.Body.Close()
			return -1, err
		}
		if total == 0 {
			resp.Body.Close()
			return -1, errors.New("探路: 总长为 0（缺 Content-Range/Content-Length）")
		}
		if err := cache.TheStore.Open(total); err != nil {
			resp.Body.Close()
			return -1, fmt.Errorf("探路: %v", err)
		}
		p.env.probe.mu.Lock()
		p.env.probe.total, p.env.probe.hasTotal, p.env.probe.name = total, true, name
		p.env.probe.mu.Unlock()
		te := end
		if te > total {
			te = total
		}
		p.curEnd.Store(int64(te)) // 文件比探路片还小：终点钳到 total
	}

	// 206 确认（非探路分段在此校验）。
	if resp.StatusCode != http.StatusPartialContent {
		resp.Body.Close()
		if probe {
			return -1, fmt.Errorf("探路: 期望 206 实得 %d", resp.StatusCode)
		}
		return -1, fmt.Errorf("期望 206 实得 %d", resp.StatusCode)
	}
	if !probe {
		if err := transport.CheckRangeStart(resp, start+written, p.env.probe.settledTotal()); err != nil {
			resp.Body.Close()
			return -1, err
		}
	}
	// 逐帧写盘循环（206 已确认无 Content-Encoding，字节即该区间原始内容）。
	frames := make(chan []byte, 64)
	pumpDone := make(chan error, 1)
	go pumpBody(resp.Body, frames, pumpDone)
	defer func() {
		resp.Body.Close()
		cancelSpan()
	}()
	var bentAt time.Time
	hasBent := false
	chanDone := uint64(0)
	for {
		endNow := uint64(p.curEnd.Load())
		if p.env.cs.cancel.Load() {
			return -1, errors.New("取消")
		}
		if probe && p.env.probe.wonByOther(p.id) {
			return -1, nil // 败者：胜者已产生，自毁收场（探路期间没写过盘）
		}
		if written >= endNow-start {
			return p.trace.firstFrameMS(), nil // 写满当前（可能被切小过的）终点
		}
		budget := time.Duration(ttfbBudget)
		if p.trace.hasSamples() {
			budget = frameStall
		}
		var frame []byte
		var pumpErr error
		select {
		case b, ok := <-frames:
			if !ok {
				// 流尽：写满终点则完成，否则报提前结束。
				eNow := uint64(p.curEnd.Load())
				if written >= eNow-start {
					return p.trace.firstFrameMS(), nil
				}
				return -1, errors.New("流提前结束")
			}
			frame = b
		case e := <-pumpDone:
			pumpErr = e
			frame = nil
		case <-time.After(budget):
			p.env.agg.Event("警报", fmt.Sprintf("通道#%d 轨迹#%d %s 静默超预算 %v", p.id, p.trace.id, p.label, budget))
			return -1, fmt.Errorf("静默超预算 %v", budget)
		}
		if pumpErr != nil {
			if errors.Is(pumpErr, io.EOF) {
				eNow := uint64(p.curEnd.Load())
				if written >= eNow-start {
					return p.trace.firstFrameMS(), nil
				}
				return -1, errors.New("流提前结束")
			}
			return -1, fmt.Errorf("流错误: %v", pumpErr)
		}
		if len(frame) == 0 {
			continue
		}
		// 探路首帧：拦已定案的败者（仲裁结果落地前最多多写一帧，按绝对位置幂等）。
		if probe && written == have && p.env.probe.wonByOther(p.id) {
			return -1, nil
		}
		if !p.alive.Load() {
			return -1, errors.New("通道已下架")
		}
		// 写帧前重读终点：切尾命令可能在等帧期间由机器人直发（零锁）。
		endNow = uint64(p.curEnd.Load())
		n := uint64(len(frame))
		if rest := endNow - (start + written); n > rest {
			n = rest
		}
		if n == 0 {
			continue // 切尾后已写满新终点：丢弃这帧多余字节
		}
		covered, err := cache.TheStore.WriteAt(start+written, frame[:n])
		if err != nil {
			return -1, fmt.Errorf("写盘失败: %v", err)
		}
		status.DoneBytes.Add(covered)
		first := chanDone == 0
		chanDone += n
		p.env.robotTx <- msgData{
			chanID: p.id, n: n,
			inFlight: endNow - (start + written + n),
			first:    first,
		}
		p.trace.record(n)
		written += n
		// 轨迹形态分段：下凹衰减持续 1s 确认降速，按时间窗投影保留量自主切尾。
		if sh, _ := p.trace.shape(time.Now()); sh == shapeDecay {
			if !hasBent {
				bentAt, hasBent = time.Now(), true
			}
		} else {
			hasBent = false
		}
		if hasBent && time.Since(bentAt) >= time.Second {
			keep, ok := p.trace.capacityIn(900, time.Now())
			if !ok || keep == 0 {
				keep = 1 << 20 // 停滞无投影：保守留 1MB，其余交快源
			}
			newEnd := start + written + keep
			if newEnd > endNow {
				newEnd = endNow
			}
			hasBent = false
			if newEnd < endNow {
				p.curEnd.Store(int64(newEnd))
				p.env.robotTx <- msgSelfCut{chanID: p.id, sp: cache.Span{Start: newEnd, End: endNow}}
				p.env.agg.Event("自保", fmt.Sprintf("通道#%d %s 降速确认, 切尾 %dB 重派", p.id, p.label, endNow-newEnd))
			}
		}
	}
}

// pumpBody：把响应体泵成帧通道（EOF 时关帧通道 + 报 io.EOF）。
func pumpBody(body io.ReadCloser, frames chan<- []byte, done chan<- error) {
	defer close(frames)
	buf := make([]byte, 64<<10)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			b := make([]byte, n)
			copy(b, buf[:n])
			frames <- b
		}
		if err != nil {
			done <- err
			return
		}
	}
}

// readFirstFrame：限时等首个非空数据帧（200 流式切换专用）。
func readFirstFrame(body io.ReadCloser, budget time.Duration) ([]byte, error) {
	deadline := time.Now().Add(budget)
	for {
		b, err := readWithBudget(body, time.Until(deadline))
		if len(b) > 0 {
			return b, nil
		}
		if err != nil {
			if errors.Is(err, errBudget) {
				return nil, errors.New("探测首帧超时")
			}
			return nil, err
		}
		if time.Now().After(deadline) {
			return nil, errors.New("探测首帧超时")
		}
	}
}

// streamOutcome：流式写盘结果。
type streamOutcome struct {
	written uint64
	err     error
}

// streamToFile：200 单流顺序写临时文件，写完发布；总长已知时校验长度；取消看取消旗。
func streamToFile(p streamParams, body io.ReadCloser, head []byte, total uint64, name string) streamOutcome {
	full, err := targetPathNamedOrURL(p.env.saveDir, p.baseURL, name)
	if err != nil {
		return streamOutcome{0, err}
	}
	if err := ensureTmpDir(); err != nil {
		return streamOutcome{0, err}
	}
	tmp := cache.PartPath()
	f, err := os.Create(tmp)
	if err != nil {
		return streamOutcome{0, fmt.Errorf("建档失败: %v", err)}
	}
	cleanup := func(keep bool) {
		f.Close()
		if !keep {
			_ = os.Remove(tmp)
		}
	}
	written := uint64(len(head))
	if p.env.cs.cancel.Load() {
		cleanup(false)
		return streamOutcome{0, errors.New("取消")}
	}
	if _, err := f.Write(head); err != nil {
		cleanup(false)
		return streamOutcome{0, fmt.Errorf("写首片失败: %v", err)}
	}
	status.DoneBytes.Store(written) // 首帧即记账：流式整包可能全在首帧里，后续循环 never 进
	for {
		if p.env.cs.cancel.Load() {
			cleanup(false)
			return streamOutcome{0, errors.New("取消")}
		}
		b, err := readWithBudget(body, frameBudget)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break // 流尽，进入长度校验
			}
			cleanup(false)
			if errors.Is(err, errBudget) {
				return streamOutcome{0, fmt.Errorf("流式读帧超时 %v", frameBudget)}
			}
			return streamOutcome{0, fmt.Errorf("流式读流失败: %v", err)}
		}
		if len(b) == 0 {
			continue
		}
		if _, err := f.Write(b); err != nil {
			cleanup(false)
			return streamOutcome{0, fmt.Errorf("写盘失败: %v", err)}
		}
		written += uint64(len(b))
		status.DoneBytes.Store(written)
	}
	if total > 0 && written != total {
		cleanup(false)
		return streamOutcome{0, fmt.Errorf("流式长度不符: 实收 %dB != 服务器总长 %dB", written, total)}
	}
	if err := f.Sync(); err != nil {
		cleanup(false)
		return streamOutcome{0, fmt.Errorf("刷盘失败: %v", err)}
	}
	cleanup(true)
	if err := cache.Publish(tmp, full); err != nil {
		return streamOutcome{0, err}
	}
	p.env.agg.Event("收尾", fmt.Sprintf("完成: %s (%dB)", full, written))
	return streamOutcome{written, nil}
}

var errBudget = errors.New("预算超时")

// readWithBudget：限时读一段（超时返回 errBudget）。
func readWithBudget(body io.ReadCloser, budget time.Duration) ([]byte, error) {
	type res struct {
		b   []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		buf := make([]byte, 64<<10)
		n, err := body.Read(buf)
		if n > 0 {
			b := make([]byte, n)
			copy(b, buf[:n])
			ch <- res{b, err} // err 可能是 EOF，但先交数据，下次再收尾
			return
		}
		ch <- res{nil, err}
	}()
	select {
	case r := <-ch:
		return r.b, r.err
	case <-time.After(budget):
		return nil, errBudget
	}
}

// ensureTmpDir：临时文件夹就绪。
func ensureTmpDir() error {
	if err := os.MkdirAll(cache.TmpDir(), 0o755); err != nil {
		return fmt.Errorf("建临时文件夹失败: %v", err)
	}
	return nil
}

// targetPathNamed / targetPathNamedOrURL：落盘文件名（服务器名优先；同名自动加 (n) 后缀）。
func targetPathNamed(dir, name string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("创建保存文件夹失败: %v", err)
	}
	first := filepath.Join(dir, name)
	if !cache.FileExists(first) {
		return first, nil
	}
	stem, ext := name, ""
	if i := strings.LastIndex(name, "."); i > 0 && i < len(name)-1 {
		stem, ext = name[:i], name[i:]
	}
	for n := 1; n <= 999; n++ {
		cand := filepath.Join(dir, fmt.Sprintf("%s (%d)%s", stem, n, ext))
		if !cache.FileExists(cand) {
			return cand, nil
		}
	}
	return "", errors.New("同名文件过多(999 个)，请换保存目录")
}

func targetPathNamedOrURL(dir, rawURL, name string) (string, error) {
	if name != "" {
		return targetPathNamed(dir, name)
	}
	return targetPathNamed(dir, transport.FileNameOf(rawURL))
}
