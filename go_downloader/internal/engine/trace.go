// 通道级连续轨迹：整条通道生命周期只记一条 (时刻, 累计字节) 二维点集，
// 按形态分段（平段/爬坡/稳态/衰减/冷启动）直接外推预计耗时，不依赖瞬时速度标量。
package engine

import (
	"sync"
	"sync/atomic"
	"time"
)

type traceShape int

const (
	shapeCold   traceShape = iota // 帧样本不足，未成形
	shapeFlat                     // 平段：等回源/卡死
	shapeRamp                     // 上凸：慢启动爬坡
	shapeSteady                   // 稳态
	shapeDecay                    // 下凹：限流/拥塞
)

const (
	traceKeep       = 8 * time.Second
	traceMaxSamples = 256
	traceMinSamples = 4
	traceMinSpan    = 300 * time.Millisecond
	traceStallMS    = 1500 * time.Millisecond // 末帧距今超此值判停滞
	traceSlopeWin   = 1200 * time.Millisecond // 最近一段的形态窗口
	neutralBPerMS   = 200.0                   // 冷启动中性兜底（200 KB/s）
)

var traceSeq atomic.Uint64

type traceSample struct {
	at  time.Time
	acc uint64 // 通道生命周期累计写字节（跨片不归零）
}

// trace：一条通道的终身轨迹；只保留最近 traceKeep / traceMaxSamples 个点。
type trace struct {
	mu      sync.Mutex
	id      uint64
	t0      time.Time
	acc     uint64 // 本通道生命周期累计写字节（跨片累加）
	samples []traceSample
}

func newTrace() *trace {
	return &trace{id: traceSeq.Add(1), t0: time.Now()}
}

// record：追加一帧新到字节，累计到本通道轨迹；旧点按时间/数量裁剪。
func (t *trace) record(n uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	t.acc += n
	t.samples = append(t.samples, traceSample{at: now, acc: t.acc})
	cut := 0
	for cut < len(t.samples) && (now.Sub(t.samples[cut].at) > traceKeep || len(t.samples)-cut > traceMaxSamples) {
		cut++
	}
	if cut > 0 {
		t.samples = append(t.samples[:0], t.samples[cut:]...)
	}
}

// hasSamples：是否已有帧样本。
func (t *trace) hasSamples() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.samples) > 0
}

// firstFrameMS：通道首帧延迟（无采样 = -1）。
func (t *trace) firstFrameMS() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.samples) == 0 {
		return -1
	}
	return t.samples[0].at.Sub(t.t0).Milliseconds()
}

// silence：末帧距今（无采样则从建连算起）。
func (t *trace) silence(now time.Time) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.samples) == 0 {
		return now.Sub(t.t0)
	}
	return now.Sub(t.samples[len(t.samples)-1].at)
}

// window：取最近 traceSlopeWin 内的点（至少 4 个），并计算前后半段斜率 B/ms。
func (t *trace) window(now time.Time) (first, mid, last traceSample, k1, k2 float64, ok bool) {
	start := 0
	for start < len(t.samples) && now.Sub(t.samples[start].at) > traceSlopeWin {
		start++
	}
	w := t.samples[start:]
	if len(w) < traceMinSamples {
		return
	}
	first, last = w[0], w[len(w)-1]
	span := last.at.Sub(first.at)
	if span < traceMinSpan || last.at.Equal(first.at) {
		return
	}
	cut := first.at.Add(span / 2)
	mi := -1
	for i := range w {
		if !w[i].at.Before(cut) {
			mi = i
			break
		}
	}
	if mi <= 0 || mi >= len(w) {
		return
	}
	mid = w[mi]
	dt1 := mid.at.Sub(first.at).Seconds() * 1000
	dt2 := last.at.Sub(mid.at).Seconds() * 1000
	if dt1 <= 0 || dt2 <= 0 {
		return
	}
	k1 = float64(mid.acc-first.acc) / dt1
	k2 = float64(last.acc-mid.acc) / dt2
	return first, mid, last, k1, k2, true
}

// shape：判当前形态；reliable = 帧数/跨度/静默均达标，可用于高精度投影。
func (t *trace) shape(now time.Time) (traceShape, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.samples) == 0 || now.Sub(t.samples[len(t.samples)-1].at) > traceStallMS {
		return shapeFlat, false
	}
	_, _, _, k1, k2, ok := t.window(now)
	if !ok {
		return shapeCold, false
	}
	if k1 < 0.001 && k2 < 0.001 {
		return shapeFlat, false
	}
	switch {
	case k2 > 1.4*k1:
		return shapeRamp, true
	case k2 < 0.6*k1:
		return shapeDecay, true
	default:
		return shapeSteady, true
	}
}

// projectMS：把当前形态外推到「还需 need 字节」所需毫秒；平段/停滞不可投影。
// 冷启动给中性兜底，让新通道能拿到第一批任务攒够帧样本。
func (t *trace) projectMS(need uint64, now time.Time) (float64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	lifeMS := now.Sub(t.t0).Milliseconds()
	cold := func() (float64, bool) {
		return float64(need)/neutralBPerMS + float64(lifeMS), true
	}
	if len(t.samples) == 0 || now.Sub(t.samples[len(t.samples)-1].at) > traceStallMS {
		return 0, false // 停滞：交给超时/冷却兜底
	}
	_, _, _, k1, k2, ok := t.window(now)
	if !ok {
		return cold()
	}
	if k1 < 0.001 && k2 < 0.001 {
		return 0, false
	}
	// 只用最近半段的斜率 k2（不跨平段/爬坡段平均），已耗静默时间自然计入。
	k := k2
	if k < 0.001 {
		return cold()
	}
	silence := now.Sub(t.samples[len(t.samples)-1].at).Milliseconds()
	return float64(need)/k + float64(silence), true
}

// capacityIn：按最近形态投影未来 windowMS 内可推进的字节数；用于自保切尾保留量。
func (t *trace) capacityIn(windowMS float64, now time.Time) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.samples) == 0 || now.Sub(t.samples[len(t.samples)-1].at) > traceStallMS {
		return 0, false
	}
	_, _, _, k1, k2, ok := t.window(now)
	if !ok {
		return uint64(neutralBPerMS * windowMS), true
	}
	k := k2
	if k < 0.001 {
		if k1 > 0.001 {
			k = k1
		} else {
			return 0, false
		}
	}
	return uint64(k * windowMS), true
}
