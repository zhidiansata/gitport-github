// 非参数经验分布轨迹单测：五段形态、全点参与、静默相位、突发脉冲与 P90 熔断预算。
package engine

import (
	"math"
	"testing"
	"time"
)

func mkTrace(pts ...traceSample) *trace {
	return &trace{t0: pts[0].at, samples: pts}
}

func pt(ms int64, acc uint64, base time.Time) traceSample {
	return traceSample{at: base.Add(time.Duration(ms) * time.Millisecond), acc: acc}
}

// 五段合成曲线：平段 → 上凸爬坡 → 稳态 → 下凹衰减 → 静默；
// 形态由近期/全局经验耗时分布对比得出，不依赖斜率。
func TestTraceFivePhases(t *testing.T) {
	base := time.Now().Add(-10 * time.Second)
	pts := []traceSample{
		// 平段（等回源）：acc 不动
		pt(0, 0, base), pt(100, 0, base), pt(200, 0, base), pt(300, 0, base),
		// 上凸爬坡：斜率 0.2 → 0.6 → 1.4 B/ms
		pt(400, 20, base), pt(500, 80, base), pt(600, 220, base),
		// 稳态：每 100ms 200B = 2 B/ms
		pt(700, 420, base), pt(800, 620, base), pt(900, 820, base), pt(1000, 1020, base),
	}
	// 爬坡段（到 700ms 为止）
	sh, reliable := mkTrace(pts[:8]...).shape(base.Add(700 * time.Millisecond))
	if sh != shapeRamp || !reliable {
		t.Fatalf("爬坡段应判 shapeRamp: got %v reliable=%v", sh, reliable)
	}
	// 稳态段
	trSteady := mkTrace(pts[5:]...)
	sh, reliable = trSteady.shape(base.Add(1000 * time.Millisecond))
	if sh != shapeSteady || !reliable {
		t.Fatalf("稳态段应判 shapeSteady: got %v reliable=%v", sh, reliable)
	}
	ms, ok := trSteady.projectMS(1000, base.Add(1000*time.Millisecond))
	if !ok || math.Abs(ms-500) > 80 {
		t.Fatalf("稳态 2 B/ms 下 1000B 的 P75 经验投影应约 500ms: got %.1f ok=%v", ms, ok)
	}
	// 衰减段
	decay := mkTrace(
		pt(0, 0, base), pt(200, 800, base), pt(400, 1600, base),
		pt(600, 1700, base), pt(800, 1740, base), pt(1000, 1760, base),
	)
	sh, reliable = decay.shape(base.Add(1000 * time.Millisecond))
	if sh != shapeDecay || !reliable {
		t.Fatalf("衰减段应判 shapeDecay: got %v reliable=%v", sh, reliable)
	}
	// 静默
	sh, reliable = trSteady.shape(base.Add(3500 * time.Millisecond))
	if sh != shapeFlat || reliable {
		t.Fatalf("静默应判 shapeFlat 且不可信: got %v reliable=%v", sh, reliable)
	}
	if _, ok := trSteady.projectMS(1000, base.Add(3500*time.Millisecond)); ok {
		t.Fatal("静默不应给出投影")
	}
}

// 冷启动帧数不足：给中性兜底投影，让新通道能拿到第一批任务攒样本。
func TestTraceColdStartFallback(t *testing.T) {
	base := time.Now()
	tr := mkTrace(pt(-100, 0, base), pt(0, 100, base))
	ms, ok := tr.projectMS(100_000, base)
	if !ok || ms <= 0 || ms > 1000 {
		t.Fatalf("冷启动应给中性兜底(100KB/200B·ms≈500ms): got %.1f ok=%v", ms, ok)
	}
}

// P75 经验分位数对「先平段后恢复」取保守值：平段起点观测耗时大，宁可把大块派给稳态源。
// 静默相位必须实打实叠加：再静默 800ms，投影就再多 800ms。
func TestTraceProjectionCountsFlatTime(t *testing.T) {
	base := time.Now().Add(-3 * time.Second)
	tr := mkTrace(
		pt(0, 0, base), pt(500, 0, base), pt(1000, 0, base),
		pt(1100, 200, base), pt(1200, 400, base), pt(1300, 600, base), pt(1400, 800, base),
	)
	ms, ok := tr.projectMS(1000, base.Add(1400*time.Millisecond))
	if !ok || ms < 900 || ms > 1300 {
		t.Fatalf("含 1s 平段的 P75 保守投影应落在 900~1300ms: got %.1f ok=%v", ms, ok)
	}
	ms2, ok := tr.projectMS(1000, base.Add(2200*time.Millisecond))
	if !ok || ms2 < ms+750 || ms2 > ms+850 {
		t.Fatalf("含 800ms 静默应比原投影多 ≈800ms: got %.1f (原 %.1f) ok=%v", ms2, ms, ok)
	}
}

// 硬断言：全点参与——改动窗口中间任意一帧（首尾不变），投影必须变化。
// 若实现退化成只看首尾两点的割线，这条测试必挂。
func TestTraceUsesEveryFrame(t *testing.T) {
	base := time.Now().Add(-2 * time.Second)
	pts := []traceSample{
		pt(0, 0, base), pt(100, 100, base), pt(200, 220, base), pt(300, 360, base),
		pt(400, 520, base), pt(500, 700, base), pt(600, 900, base), pt(700, 1120, base),
	}
	tr := mkTrace(pts...)
	ref, ok := tr.projectMS(1000, base.Add(700*time.Millisecond))
	if !ok {
		t.Fatal("参考投影失败")
	}
	for mid := 2; mid <= len(pts)-3; mid++ {
		modified := append([]traceSample(nil), pts...)
		modified[mid].acc += 1000 // 只动中间一帧，首尾完全相同
		got, ok := mkTrace(modified...).projectMS(1000, base.Add(700*time.Millisecond))
		if !ok || math.Abs(got-ref) < 1 {
			t.Fatalf("中间帧 #%d 未影响投影（疑似退化为两点割线）: ref=%.1f got=%.1f", mid, ref, got)
		}
	}
}

// 突发脉冲：每 300ms 吐一波 300B，其余时间无帧；经验 P35 容量应尊重平段空隙，
// 且静默相位必须先扣掉预算窗口（已卡 600ms 时 capacityIn(600ms) 只能按剩余 300ms 算）。
func TestTracePulseAndSilencePhase(t *testing.T) {
	base := time.Now().Add(-2 * time.Second)
	pts := []traceSample{pt(0, 0, base)}
	for i := 1; i <= 8; i++ {
		pts = append(pts, pt(int64(i*300), uint64(i*300), base))
	}
	tr := mkTrace(pts...)
	cap, ok := tr.capacityIn(600, base.Add(2400*time.Millisecond))
	if !ok || cap > 700 || cap < 200 {
		t.Fatalf("脉冲下 600ms 内 P35 容量应保守(200~700B): got %d ok=%v", cap, ok)
	}
	capSilent, ok := tr.capacityIn(600, base.Add(3000*time.Millisecond)) // 末帧后静默 600ms
	if !ok || capSilent > cap/2 {
		t.Fatalf("静默 600ms 后 capacityIn(600ms) 应几乎归零（预算被静默占满）: got %d (无静默 %d)", capSilent, cap)
	}
}

// capacityIn：稳态 2 B/ms 下 900ms 的 P35 保守下界约 1800B。
func TestTraceCapacityIn(t *testing.T) {
	base := time.Now().Add(-2 * time.Second)
	tr := mkTrace(
		pt(0, 0, base), pt(300, 600, base), pt(600, 1200, base),
		pt(900, 1800, base), pt(1200, 2400, base),
	)
	cap, ok := tr.capacityIn(900, base.Add(1200*time.Millisecond))
	if !ok || cap < 1600 || cap > 2000 {
		t.Fatalf("2 B/ms × 900ms ≈1800B: got %d ok=%v", cap, ok)
	}
}

// 调度侧 P90 熔断预算：下限防误杀、上限不越过传输层硬火警。
func TestTraceDynamicStallBudget(t *testing.T) {
	base := time.Now().Add(-2 * time.Second)
	pts := []traceSample{pt(0, 0, base)}
	acc := uint64(0)
	for i := 1; i <= 20; i++ {
		acc += 100
		pts = append(pts, pt(int64(i*50), acc, base)) // 均 50ms 间隔
	}
	tr := mkTrace(pts...)
	if b := tr.dynamicStallBudget(2 * time.Second); b != 800*time.Millisecond {
		t.Fatalf("P90=50ms 时预算应钳在下限 800ms: got %v", b)
	}
	for i := 15; i < 20; i++ {
		pts[i].at = pts[i-1].at.Add(600 * time.Millisecond)
	}
	tr = mkTrace(pts...)
	if b := tr.dynamicStallBudget(2 * time.Second); b <= 800*time.Millisecond || b > 2*time.Second {
		t.Fatalf("长间隔拉高 P90 后预算应在 (800ms, 2s] 内: got %v", b)
	}
}
