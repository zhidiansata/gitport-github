// 通道级连续轨迹：整条通道生命周期只记一条 (时刻, 累计字节) 二维点集，
// 非参数经验分布预测：以每个历史点为起点扫描真实耗时/吞吐，时间衰减加权取分位数，
// 不拟合直线/抛物线，不计算速度标量，适配突发、停顿、脉冲交错的公益镜像。
package engine

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type traceShape int

const (
	shapeCold   traceShape = iota // 帧样本不足，未成形
	shapeFlat                     // 平段：等回源/卡死
	shapeRamp                     // 上凸：推进节奏加快
	shapeSteady                   // 稳态
	shapeDecay                    // 下凹：限流/拥塞
)

const (
	traceKeep       = 8 * time.Second
	traceMaxSamples = 256
	traceMinSamples = 4
	traceMinSpan    = 250 * time.Millisecond
	traceMinSpanMS  = 250.0                   // 毫秒表示，与 msBetween 同量纲
	traceStallMS    = 1500 * time.Millisecond // 末帧距今超此值判停滞
	traceHalfLifeMS = 1200.0                  // 经验样本时间衰减半衰期
	shapeHalfLifeMS = 400.0                   // 形态判定的近期权重半衰期
	neutralBPerMS   = 200.0                   // 冷启动中性兜底（200 KB/s）
	stallBudgetMin  = 800 * time.Millisecond  // P90 预算下限（防误杀正常等回源间隙）
	stallBudgetP90K = 5                       // P90 帧间隔倍数
	quantileECT     = 0.75                    // 预计耗时取保守 P75
	quantileCap     = 0.35                    // 切尾保留量取保守 P35
)

var traceSeq atomic.Uint64

type traceSample struct {
	at  time.Time
	acc uint64 // 通道生命周期累计写字节（跨片不归零）
}

type weightedObs struct {
	val    float64
	weight float64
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

// decayWeight：采样越靠近现在权重越高；较早的等回源平段自动淡出。
func decayWeight(ageMS, halfMS float64) float64 {
	if ageMS <= 0 {
		return 1
	}
	return math.Exp(-math.Ln2 * (ageMS / halfMS))
}

// weightedQuantile：加权经验分位数（q ∈ [0,1]），无任何参数方程。
func weightedQuantile(obs []weightedObs, q float64) float64 {
	if len(obs) == 0 {
		return 0
	}
	if len(obs) == 1 {
		return obs[0].val
	}
	sort.Slice(obs, func(i, j int) bool { return obs[i].val < obs[j].val })
	var totalW float64
	for _, o := range obs {
		totalW += o.weight
	}
	if totalW <= 0 {
		return obs[len(obs)/2].val
	}
	target := totalW * q
	var accW float64
	for _, o := range obs {
		accW += o.weight
		if accW >= target {
			return o.val
		}
	}
	return obs[len(obs)-1].val
}

// msBetween：两时刻之间的毫秒数（浮点，避免同毫秒帧丢失精度）。
func msBetween(a, b time.Time) float64 {
	return float64(b.Sub(a).Microseconds()) / 1000.0
}

// empiricalTimeForBytes：以轨迹每个历史点为起点，双指针扫描真实推进 goal 字节所耗时间；
// 若该起点到末帧的累计仍不足 goal，则按该起点自己这段真实历史比例外推（仍非全局割线）。
// 返回时间衰减加权的 P75 耗时；改任意中间一帧都会改变多个起点的观测值。
func (t *trace) empiricalTimeForBytes(goal uint64, now time.Time) (float64, bool) {
	s := t.samples
	n := len(s)
	if n < traceMinSamples {
		return 0, false
	}
	spanBytes := s[n-1].acc - s[0].acc
	if spanBytes == 0 || msBetween(s[0].at, s[n-1].at) < traceMinSpanMS {
		return 0, false
	}
	obs := make([]weightedObs, 0, n-1)
	j := 1
	for i := 0; i < n-1; i++ {
		if j <= i {
			j = i + 1
		}
		for j < n && s[j].acc-s[i].acc < goal {
			j++
		}
		var dtMS, anchorMS float64
		if j < n {
			dy := s[j].acc - s[i].acc
			dtMS = msBetween(s[i].at, s[j].at)
			// 跨越 goal 的最后一帧按字节占比扣回时间，保证中间帧变化连续响应。
			if dy > goal && j > i+1 {
				prevDY := s[j-1].acc - s[i].acc
				lastStepDY := dy - prevDY
				lastStepDT := msBetween(s[j-1].at, s[j].at)
				if lastStepDY > 0 && lastStepDT > 0 {
					dtMS -= (float64(dy-goal) / float64(lastStepDY)) * lastStepDT
				}
			}
			anchorMS = msBetween(s[j].at, now)
		} else {
			avail := s[n-1].acc - s[i].acc
			spanMS := msBetween(s[i].at, s[n-1].at)
			if avail == 0 || spanMS <= 0 {
				break
			}
			dtMS = spanMS * (float64(goal) / float64(avail))
			anchorMS = msBetween(s[n-1].at, now)
		}
		if dtMS < 0.01 {
			dtMS = 0.01
		}
		obs = append(obs, weightedObs{val: dtMS, weight: decayWeight(anchorMS, traceHalfLifeMS)})
	}
	if len(obs) == 0 {
		return 0, false
	}
	return weightedQuantile(obs, quantileECT), true
}

// empiricalBytesInWindow：以历史每个点为起点，统计真实长度 winMS 的时间窗内推进字节数；
// 不足 winMS 的尾段按该起点真实历史比例外推，返回时间衰减加权的 P35 保守下界。
func (t *trace) empiricalBytesInWindow(winMS float64, now time.Time) (uint64, bool) {
	s := t.samples
	n := len(s)
	if n < traceMinSamples {
		return 0, false
	}
	spanBytes := s[n-1].acc - s[0].acc
	if spanBytes == 0 || msBetween(s[0].at, s[n-1].at) < traceMinSpanMS {
		return 0, false
	}
	obs := make([]weightedObs, 0, n-1)
	j := 1
	for i := 0; i < n-1; i++ {
		if j <= i {
			j = i + 1
		}
		for j < n && msBetween(s[i].at, s[j].at) < winMS {
			j++
		}
		var dy float64
		var anchorMS float64
		if j < n {
			dy = float64(s[j].acc - s[i].acc)
			dtMS := msBetween(s[i].at, s[j].at)
			// 跨越 winMS 的最后一帧按时间占比扣回字节。
			if dtMS > winMS && j > i+1 {
				prevDY := float64(s[j-1].acc - s[i].acc)
				lastStepDY := float64(s[j].acc - s[j-1].acc)
				lastStepDT := msBetween(s[j-1].at, s[j].at)
				if lastStepDT > 0 {
					use := (winMS - msBetween(s[i].at, s[j-1].at)) / lastStepDT
					if use < 0 {
						use = 0
					}
					if use > 1 {
						use = 1
					}
					dy = prevDY + lastStepDY*use
				}
			}
			anchorMS = msBetween(s[j].at, now)
		} else {
			totalMS := msBetween(s[i].at, s[n-1].at)
			if totalMS <= 0 {
				break
			}
			dy = float64(s[n-1].acc-s[i].acc) * (winMS / totalMS)
			anchorMS = msBetween(s[n-1].at, now)
		}
		obs = append(obs, weightedObs{val: dy, weight: decayWeight(anchorMS, traceHalfLifeMS)})
	}
	if len(obs) == 0 {
		return 0, false
	}
	return uint64(weightedQuantile(obs, quantileCap)), true
}

// shape：对比「近期加权」与「全窗口等权」完成基准字节所需的经验时间分布中位数，
// 近期耗时明显缩短 = 加速爬坡，明显拉长 = 限流衰减；不计算任何斜率。
func (t *trace) shape(now time.Time) (traceShape, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.samples
	n := len(s)
	if n == 0 || now.Sub(s[n-1].at) > traceStallMS {
		return shapeFlat, false
	}
	spanBytes := s[n-1].acc - s[0].acc
	if n < traceMinSamples || msBetween(s[0].at, s[n-1].at) < traceMinSpanMS || spanBytes == 0 {
		return shapeCold, false
	}
	probe := spanBytes / 4
	if probe == 0 {
		probe = 1
	}
	recentObs := make([]weightedObs, 0, n-1)
	globalObs := make([]weightedObs, 0, n-1)
	j := 1
	for i := 0; i < n-1; i++ {
		if j <= i {
			j = i + 1
		}
		for j < n && s[j].acc-s[i].acc < probe {
			j++
		}
		var dtMS float64
		if j < n {
			dtMS = msBetween(s[i].at, s[j].at)
		} else {
			avail := s[n-1].acc - s[i].acc
			totalMS := msBetween(s[i].at, s[n-1].at)
			if avail == 0 || totalMS <= 0 {
				break
			}
			dtMS = totalMS * (float64(probe) / float64(avail))
		}
		// 按起点 i 的新近度加权：只看「最近起步的这段节奏」，不把终点在近期但起点在平段的旧观测算成新节奏。
		anchorMS := msBetween(s[i].at, now)
		recentObs = append(recentObs, weightedObs{val: dtMS, weight: decayWeight(anchorMS, shapeHalfLifeMS)})
		globalObs = append(globalObs, weightedObs{val: dtMS, weight: 1})
	}
	if len(recentObs) < 2 {
		return shapeSteady, true
	}
	tRecent := weightedQuantile(recentObs, 0.50)
	tGlobal := weightedQuantile(globalObs, 0.50)
	if tGlobal <= 0 {
		return shapeSteady, true
	}
	switch {
	case tRecent < 0.70*tGlobal:
		return shapeRamp, true
	case tRecent > 1.40*tGlobal:
		return shapeDecay, true
	default:
		return shapeSteady, true
	}
}

// projectMS：全点经验分布 P75 外推「还需 need 字节」的耗时，并叠加当前静默相位。
// 冷启动给中性兜底；停滞返回不可投影，交给超时/冷却兜底。
func (t *trace) projectMS(need uint64, now time.Time) (float64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if need == 0 {
		return 0, true
	}
	lifeMS := msBetween(t.t0, now)
	cold := func() (float64, bool) {
		return float64(need)/neutralBPerMS + lifeMS, true
	}
	if len(t.samples) == 0 || now.Sub(t.samples[len(t.samples)-1].at) > traceStallMS {
		return 0, false
	}
	estMS, ok := t.empiricalTimeForBytes(need, now)
	if !ok {
		return cold()
	}
	silenceMS := msBetween(t.samples[len(t.samples)-1].at, now)
	return estMS + silenceMS, true
}

// capacityIn：全点经验时间窗 P35 保守下界；先扣掉当前静默相位，再算未来窗口容量。
func (t *trace) capacityIn(windowMS float64, now time.Time) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if windowMS <= 0 {
		return 0, true
	}
	s := t.samples
	n := len(s)
	if n == 0 || now.Sub(s[n-1].at) > traceStallMS {
		return 0, false
	}
	// 修正：静默已消耗的时间必须先占掉预算窗口，否则会给卡死的慢源留过大尾巴。
	silenceMS := msBetween(s[n-1].at, now)
	eff := windowMS - silenceMS
	if eff <= 0 {
		return 0, true
	}
	cap, ok := t.empiricalBytesInWindow(eff, now)
	if !ok {
		return uint64(neutralBPerMS * eff), true
	}
	return cap, true
}

// dynamicStallBudget：最近 16 帧间隔的 P90 经验分位数 × 5，钳在 [800ms, fallback] 内。
// 仅用于调度侧跳过疑似卡死通道，传输层 frameStall 硬火警不变（避免误杀正常等回源间隙）。
func (t *trace) dynamicStallBudget(fallback time.Duration) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(t.samples)
	if n < 6 {
		return fallback
	}
	start := n - 1 - 16
	if start < 0 {
		start = 0
	}
	dts := make([]time.Duration, 0, n-1-start)
	for i := start + 1; i < n; i++ {
		dts = append(dts, t.samples[i].at.Sub(t.samples[i-1].at))
	}
	sort.Slice(dts, func(i, j int) bool { return dts[i] < dts[j] })
	p90 := dts[int(float64(len(dts)-1)*0.90)]
	budget := p90 * stallBudgetP90K
	if budget < stallBudgetMin {
		budget = stallBudgetMin
	}
	if budget > fallback {
		budget = fallback
	}
	return budget
}
