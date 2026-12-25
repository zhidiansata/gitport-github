// 通道子任务（每通道一个 goroutine）：建立即自拨号、报就绪（DialOK）后领片（先建后给）；
// 一条常驻 h1 连接收区间逐帧写盘；跟跳、切尾识别、meter 测速轴、自保切尾都在这一侧。
// 对齐 src/server/mitm/download/channel.rs。
package main

import (
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
	"golang.org/x/net/http2"
)

// hasContentEncoding：响应是否带实际压缩编码（identity 视为未压缩）。
func hasContentEncoding(resp *http.Response) bool {
	enc := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	return enc != "" && enc != "identity"
}

// decodeBody：按 Content-Encoding 包解码器——只用于 200 整包流式响应（镜像会无视
// Accept-Encoding: identity 强推 gzip；整包解码后即完整原文）。
// 206 区间响应带压缩时 Range 落在压缩字节上，各片解码后拼不回原文，已在 downloadSpan 拒收。
func decodeBody(resp *http.Response) (io.ReadCloser, error) {
	switch strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding"))) {
	case "", "identity":
		return resp.Body, nil
	case "gzip":
		return gzip.NewReader(resp.Body)
	case "deflate":
		// 生态里 "deflate" 多为 zlib 包装；裸 flate 罕见，首读失败不兜底（fail-fast）。
		return zlib.NewReader(resp.Body)
	case "br":
		// brotli.Reader 无 Close，借 NopCloser 成形；底层 resp.Body 由调用方 defer 关。
		return io.NopCloser(brotli.NewReader(resp.Body)), nil
	case "zstd":
		zr, err := zstd.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		return zr.IOReadCloser(), nil
	default:
		return nil, fmt.Errorf("不认识的 Content-Encoding: %q", resp.Header.Get("Content-Encoding"))
	}
}

// 预算常量（对齐 channel.rs）。
const (
	probeFrameBudget = 12 * time.Second // 探测等首帧
	frameBudget      = 30 * time.Second // 下载读单帧兜底（流式）
	frameStall       = 2 * time.Second  // 传输期硬火警：单帧 2s 没到 = 通道坏
	ttfbBudget       = 3 * time.Second  // 首帧爬坡预算
	maxHops          = 6                // 跟跳上限
	probeHeadBudget  = 30 * time.Second // 探路响应头预算（大仓打包慢）
)

// spanJob：交给通道的一片活儿（probe = 探路片）。
type spanJob struct {
	sp    spanT
	probe bool
}

// chanParams：通道子任务入参。
type chanParams struct {
	id      uint64
	baseURL string
	jobs    chan spanJob
	curEnd  *atomic.Int64
	alive   *atomic.Bool
	env     *chanEnv
	results chan<- chanResult
	label   string
}

// cancelState：取消/流式/存活计数/孤儿钟（原子，热路径无锁）。
type cancelState struct {
	cancel       atomic.Bool
	streaming    atomic.Bool
	aliveWorkers atomic.Int64
	orphanFlag   atomic.Bool
}

func stopped(cs *cancelState) bool {
	return cs.cancel.Load() || cs.streaming.Load()
}

// probeState：探路态（探路通道写、主流程读）。
type probeState struct {
	mu        sync.Mutex
	probeWon  uint64 // 胜出通道号（0 = 未定）
	total     uint64 // 探大小定案的总长（0 = 未定案）
	hasTotal  bool
	name      string
	headLen   uint64
	streamDone  bool
	streamError string
	streamWritten uint64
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

// meter：通道测速时间轴（每片一条，片完封板转只读）。
type meter struct {
	id      uint64
	t0      time.Time
	mu      sync.Mutex
	samples []sample // (时刻, 本片累计写入)
	done    bool
}

type sample struct {
	at  time.Time
	acc uint64
}

var meterSeq atomic.Uint64

func newMeter() *meter {
	return &meter{id: meterSeq.Add(1), t0: time.Now()}
}

func (m *meter) record(progress uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done {
		return
	}
	m.samples = append(m.samples, sample{time.Now(), progress})
}

func (m *meter) seal() {
	m.mu.Lock()
	m.done = true
	m.mu.Unlock()
}

func (m *meter) hasSamples() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.samples) > 0
}

// firstFrameMS：首帧延迟（无采样 = -1）。
func (m *meter) firstFrameMS() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.samples) == 0 {
		return -1
	}
	return m.samples[0].at.Sub(m.t0).Milliseconds()
}

// recentRate：最近 1.5s 窗口的实际速率 B/s（首尾累计相减 ÷ 跨度）；样本 <2 帧或跨度 <250ms = nil。
func (m *meter) recentRate() *float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.samples) < 2 {
		return nil
	}
	last := m.samples[len(m.samples)-1]
	cutoff := last.at.Add(-1500 * time.Millisecond)
	var first *sample
	for i := range m.samples {
		if !m.samples[i].at.Before(cutoff) {
			first = &m.samples[i]
			break
		}
	}
	if first == nil {
		return nil
	}
	elapsed := last.at.Sub(first.at).Seconds()
	if elapsed < 0.25 {
		return nil
	}
	acc := last.acc - first.acc
	r := float64(acc) / elapsed
	return &r
}

// bent：曲线折弯检测——样本按时间中点分前后两段比斜率，K2 < 0.5×K1 = 后半明显变缓。
// 样本 <4、总跨度 <1s、K1=0 → 不判。
func (m *meter) bent() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.samples) < 4 {
		return false
	}
	s0, sn := m.samples[0], m.samples[len(m.samples)-1]
	total := sn.at.Sub(s0.at)
	if total < time.Second {
		return false
	}
	mid := s0.at.Add(total / 2)
	var midS *sample
	for i := range m.samples {
		if !m.samples[i].at.Before(mid) {
			midS = &m.samples[i]
			break
		}
	}
	if midS == nil {
		return false
	}
	k1 := float64(midS.acc-s0.acc) / midS.at.Sub(s0.at).Seconds()
	k2 := float64(sn.acc-midS.acc) / sn.at.Sub(midS.at).Seconds()
	if k1 < 0.001 {
		k1 = 0.001
	}
	if k2 < 0.001 {
		k2 = 0.001
	}
	return k1 > 0 && k2 < 0.5*k1
}

// channelTask：通道子任务——建立即自拨号（拨号策略按 host 现判），拨好报就绪，
// 机器人收到才交付名下首片；领片逐帧写盘，片完报记账，失败交回机器人。
func channelTask(p chanParams) {
	host := hostOf(p.baseURL)
	t1 := time.Now()
	// 建连 = DLT1 隧道 + TLS(ALPN h2) + h2 连接（镜像带 SNI=host，GitHub 无 SNI）。
	// 预建连接由首个请求直接使用（先建后给边界的"建"就是真建连）。
	conn, endpoint, err := dialTunnel(p.env.svcAddr, host)
	if err != nil {
		p.results <- chanResult{p.id, chanExit{exitDialFailed, fmt.Sprintf("建连失败: %v", err)}}
		return
	}
	if stopped(p.env.cs) || !p.alive.Load() {
		_ = conn.Close()
		p.results <- chanResult{p.id, chanExit{exitStopped, ""}}
		return
	}
	sni := ""
	if p.env.mirror {
		sni = host
	}
	tlsC, err := utlsHandshake(conn, sni)
	if err != nil {
		p.results <- chanResult{p.id, chanExit{exitDialFailed, err.Error()}}
		return
	}
	t1ms := time.Since(t1).Milliseconds()
	p.env.robotTx <- msgDialOK{chanID: p.id, t1ms: t1ms, endpoint: endpoint}
	p.env.agg.Event("通道", fmt.Sprintf("通道#%d %s ✅h2 %s", p.id, p.label, endpoint))

	cc, err := newChanConn(tlsC, p.env.svcAddr, p.env.mirror)
	if err != nil {
		p.results <- chanResult{p.id, chanExit{exitDialFailed, err.Error()}}
		return
	}
	cc.endpoint = endpoint
	defer cc.close()

	curURL := p.baseURL
	for job := range p.jobs {
		start, end := job.sp.Start, job.sp.End
		p.curEnd.Store(int64(end))
		if stopped(p.env.cs) || !p.alive.Load() {
			p.results <- chanResult{p.id, chanExit{exitStopped, ""}}
			return
		}
		p.env.robotTx <- msgSpanStart{chanID: p.id, inFlight: end - start}
		t2, err := downloadSpan(p, cc, &curURL, start, end, job.probe)
		if err != nil {
			if err.Error() == "取消" {
				p.results <- chanResult{p.id, chanExit{exitStopped, ""}}
				return
			}
			p.results <- chanResult{p.id, chanExit{exitDownloadFailed, err.Error()}}
			return
		}
		// 探路片收场：流式胜者与败者退场；分段胜者收满后留下接着干。
		if job.probe {
			if p.env.cs.streaming.Load() || p.env.probe.wonByOther(p.id) {
				p.results <- chanResult{p.id, chanExit{exitStopped, ""}}
				return
			}
			p.env.agg.Event("探路", fmt.Sprintf("%s 通道#%d 探路片收满 %dB 落盘", p.label, p.id, end))
		}
		// 自裁判定：终点被切尾命令改小过 = 加速器已判此通道出局，断开收工。
		filledTo := uint64(p.curEnd.Load())
		if !job.probe && filledTo < end {
			p.env.agg.Event("来源", fmt.Sprintf("%s 通道#%d 切尾片收工[%d,%d), 自裁断开", p.label, p.id, start, filledTo))
			p.env.robotTx <- msgSpanDone{chanID: p.id, t2ms: t2}
			p.results <- chanResult{p.id, chanExit{exitStopped, ""}}
			return
		}
		p.env.robotTx <- msgSpanDone{chanID: p.id, t2ms: t2}
		p.env.agg.Event("来源", fmt.Sprintf("%s 通道#%d 片完成 [%d,%d)", p.label, p.id, start, end))
	}
	p.results <- chanResult{p.id, chanExit{exitStopped, ""}}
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
func downloadSpan(p chanParams, cc *chanConn, curURL *string, start, end uint64, probe bool) (int64, error) {
	spanCtx, cancelSpan := context.WithCancel(context.Background())
	defer cancelSpan()
	// 续传点：这片起点往后覆盖表连续盖到了哪（探路片恒从头下）。整片已盖住直接完成。
	have := uint64(0)
	if !probe {
		have = theStore.haveFrom(start, end)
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
	m := newMeter()
	hops := 0
	for {
		if hops >= maxHops {
			return -1, errors.New("跟跳次数超限")
		}
		hops++
		req, err := newRangeReq(spanCtx, *curURL, start+written, end-1)
		if err != nil {
			return -1, fmt.Errorf("请求构造失败: %w", err)
		}
		r, err := doRoundTripBudget(cc.cc, req, headBudget)
		if err != nil {
			return -1, fmt.Errorf("取响应头失败: %v", err)
		}
		if r.StatusCode >= 300 && r.StatusCode < 400 {
			loc := r.Header.Get("Location")
			if loc == "" {
				r.Body.Close()
				return -1, errRedirectWithoutLocation
			}
			newURL := resolveLocation(*curURL, loc)
			p.env.agg.Event("片路", fmt.Sprintf("跳转 %s → %s", hostOf(*curURL), hostOf(newURL)))
			*curURL = newURL // 新址写回通道，下一片不再重复跟跳
			r.Body.Close()   // 跳转响应体不读
			// h2 连接按 host 绑定：跟跳换 host = 换腿重拨（新隧道新流）。
			if err := cc.dialLeg(hostOf(newURL)); err != nil {
				return -1, fmt.Errorf("跟跳建连失败: %v", err)
			}
			continue
		}
		resp = r
		break
	}
	// 206 区间响应带 Content-Encoding 直接拒收：Range 按压缩字节切（实测 Content-Range
	// 总长是压缩后尺寸，解码后短于总长会卡死），分片解码后也无法拼回原文，换源即可。
	if resp.StatusCode == http.StatusPartialContent && hasContentEncoding(resp) {
		resp.Body.Close()
		return -1, errors.New("206 区间响应带 Content-Encoding（Range 落在压缩流上）")
	}

	// 探路响应头处理（探路片专享）：先分流再校验——200（不支持 Range）走流式，206 校验起点。
	if probe {
		if !usable(resp) {
			resp.Body.Close()
			return -1, fmt.Errorf("探路: 非文件响应 %d", resp.StatusCode)
		}
		total := totalOf(resp)
		name := dispositionName(resp.Header)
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
			streamBody, derr := decodeBody(resp)
			if derr != nil {
				resp.Body.Close()
				p.env.probe.mu.Lock()
				p.env.probe.streamDone, p.env.probe.streamError = true, fmt.Sprintf("解码响应体失败: %v", derr)
				p.env.probe.mu.Unlock()
				return -1, nil
			}
			outcome := streamToFile(p, spanCtx, streamBody, head, total, name)
			resp.Body.Close()
			p.env.probe.mu.Lock()
			p.env.probe.streamDone = true
			if outcome.err != nil {
				p.env.probe.streamError = outcome.err.Error()
			} else {
				p.env.probe.streamWritten = outcome.written
			}
			p.env.probe.mu.Unlock()
			return -1, nil
		}
		// 206：起点必须等于请求起点、总长须与已定案一致。
		if err := checkRangeStart(resp, start+written, p.env.probe.settledTotal()); err != nil {
			resp.Body.Close()
			return -1, err
		}
		if total == 0 {
			resp.Body.Close()
			return -1, errors.New("探路: 总长为 0（缺 Content-Range/Content-Length）")
		}
		if err := theStore.open(total); err != nil {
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
		if err := checkRangeStart(resp, start+written, p.env.probe.settledTotal()); err != nil {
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
			return m.firstFrameMS(), nil // 写满当前（可能被切小过的）终点
		}
		budget := time.Duration(ttfbBudget)
		if m.hasSamples() {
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
					return m.firstFrameMS(), nil
				}
				return -1, errors.New("流提前结束")
			}
			frame = b
		case e := <-pumpDone:
			pumpErr = e
			frame = nil
		case <-time.After(budget):
			m.seal()
			p.env.agg.Event("警报", fmt.Sprintf("通道#%d 测速轴#%d %s 静默超预算 %v", p.id, m.id, p.label, budget))
			return -1, fmt.Errorf("静默超预算 %v", budget)
		}
		if pumpErr != nil {
			if errors.Is(pumpErr, io.EOF) {
				eNow := uint64(p.curEnd.Load())
				if written >= eNow-start {
					return m.firstFrameMS(), nil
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
		covered, err := theStore.writeAt(start+written, frame[:n])
		if err != nil {
			return -1, fmt.Errorf("写盘失败: %v", err)
		}
		totalDone.Add(covered)
		first := chanDone == 0
		chanDone += n
		p.env.robotTx <- msgData{
			chanID: p.id, n: n,
			inFlight: endNow - (start + written + n),
			first:    first,
		}
		m.record(written + n)
		written += n
		// 曲线折弯检测：首记后满 1s 复查仍折弯 = 确认降速，自主切尾重派。
		if m.bent() {
			if !hasBent {
				bentAt, hasBent = time.Now(), true
			}
		} else {
			hasBent = false
		}
		if hasBent && time.Since(bentAt) >= time.Second {
			v := 0.0
			if r := m.recentRate(); r != nil {
				v = *r
			}
			keep := uint64(v * 0.9)
			newEnd := start + written + keep
			if newEnd > endNow {
				newEnd = endNow
			}
			hasBent = false
			if newEnd < endNow {
				p.curEnd.Store(int64(newEnd))
				p.env.robotTx <- msgTailOrphan{chanID: p.id, sp: spanT{newEnd, endNow}}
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
	type res struct {
		b   []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		buf := make([]byte, 64<<10)
		for {
			n, err := body.Read(buf)
			if n > 0 {
				b := make([]byte, n)
				copy(b, buf[:n])
				ch <- res{b, nil}
				return
			}
			if err != nil {
				ch <- res{nil, err}
				return
			}
		}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		return r.b, nil
	case <-time.After(budget):
		return nil, errors.New("探测首帧超时")
	}
}

// streamOutcome：流式写盘结果。
type streamOutcome struct {
	written uint64
	err     error
}

// streamToFile：200 单流顺序写临时文件，写完发布；总长已知时校验长度；取消看取消旗。
func streamToFile(p chanParams, spanCtx context.Context, body io.ReadCloser, head []byte, total uint64, name string) streamOutcome {
	full, err := targetPathNamedOrURL(p.env.saveDir, p.baseURL, name)
	if err != nil {
		return streamOutcome{0, err}
	}
	if err := ensureTmpDir(); err != nil {
		return streamOutcome{0, err}
	}
	tmp := partPath()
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
	totalDone.Store(written) // 首帧即记账：流式整包可能全在首帧里，后续循环 never 进
	for {
		if p.env.cs.cancel.Load() {
			cleanup(false)
			return streamOutcome{0, errors.New("取消")}
		}
		b, err := readWithBudget(spanCtx, body, frameBudget)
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
		totalDone.Store(written)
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
	if err := publish(tmp, full); err != nil {
		return streamOutcome{0, err}
	}
	p.env.agg.Event("收尾", fmt.Sprintf("完成: %s (%dB)", full, written))
	return streamOutcome{written, nil}
}

var errBudget = errors.New("预算超时")

// readWithBudget：限时读一段（超时返回 errBudget）。
func readWithBudget(ctx context.Context, body io.ReadCloser, budget time.Duration) ([]byte, error) {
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
	if err := os.MkdirAll(tmpDir(), 0o755); err != nil {
		return fmt.Errorf("建临时文件夹失败: %v", err)
	}
	return nil
}

// fileExists：目标是否已存在。
func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// targetPathNamed / targetPathNamedOrURL：落盘文件名（服务器名优先；同名自动加 (n) 后缀）。
func targetPathNamed(dir, name string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("创建保存文件夹失败: %v", err)
	}
	first := filepath.Join(dir, name)
	if !fileExists(first) {
		return first, nil
	}
	stem, ext := name, ""
	if i := strings.LastIndex(name, "."); i > 0 && i < len(name)-1 {
		stem, ext = name[:i], name[i:]
	}
	for n := 1; n <= 999; n++ {
		cand := filepath.Join(dir, fmt.Sprintf("%s (%d)%s", stem, n, ext))
		if !fileExists(cand) {
			return cand, nil
		}
	}
	return "", errors.New("同名文件过多(999 个)，请换保存目录")
}

func targetPathNamedOrURL(dir, rawURL, name string) (string, error) {
	if name != "" {
		return targetPathNamed(dir, name)
	}
	return targetPathNamed(dir, fileNameOf(rawURL))
}
