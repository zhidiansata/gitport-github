// 通道轨迹形态分段与投影单测：用合成曲线覆盖平段/爬坡/稳态/衰减/静默/冷启动。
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
// 验证各段形态识别和投影阻塞，而不是把整条曲线压成一个速度。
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
	tr := mkTrace(pts...)

	// 爬坡段（窗口末 1.2s 覆盖平段尾部+爬坡）应识别为上凸
	sh, reliable := tr.shape(base.Add(700 * time.Millisecond))
	if sh != shapeRamp || !reliable {
		t.Fatalf("爬坡段应判 shapeRamp: got %v reliable=%v", sh, reliable)
	}
	// 稳态段（窗口全是稳态）应识别为稳态，且投影按最近段斜率 ≈2 B/ms
	trSteady := mkTrace(pts[5:]...)
	sh, reliable = trSteady.shape(base.Add(1000 * time.Millisecond))
	if sh != shapeSteady || !reliable {
		t.Fatalf("稳态段应判 shapeSteady: got %v reliable=%v", sh, reliable)
	}
	ms, ok := trSteady.projectMS(1000, base.Add(1000*time.Millisecond))
	if !ok || math.Abs(ms-500) > 80 {
		t.Fatalf("1000B 按 2 B/ms 投影应约 500ms: got %.1f ok=%v", ms, ok)
	}
	// 衰减段：后半斜率明显小于前半
	decay := mkTrace(
		pt(0, 0, base), pt(200, 800, base), pt(400, 1600, base),
		pt(600, 1700, base), pt(800, 1740, base), pt(1000, 1760, base),
	)
	sh, reliable = decay.shape(base.Add(1000 * time.Millisecond))
	if sh != shapeDecay || !reliable {
		t.Fatalf("衰减段应判 shapeDecay: got %v reliable=%v", sh, reliable)
	}
	// 静默：末帧距今 >1.5s，不可投影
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

// 投影只用最近一段斜率，不跨平段平均：等待 1s 后再以 2 B/ms 稳态吐 1000B，
// 投影应 ≈1000ms 等待 + 500ms 推进，而不是整窗平均得出的虚高速度。
func TestTraceProjectionCountsFlatTime(t *testing.T) {
	base := time.Now().Add(-3 * time.Second)
	tr := mkTrace(
		pt(0, 0, base), pt(500, 0, base), pt(1000, 0, base),
		pt(1100, 200, base), pt(1200, 400, base), pt(1300, 600, base), pt(1400, 800, base),
	)
	ms, ok := tr.projectMS(1000, base.Add(1400*time.Millisecond))
	if !ok || ms < 450 || ms > 650 {
		t.Fatalf("最近段 2 B/ms 应投影 ≈500ms（平段已耗时间由 silence 计）: got %.1f ok=%v", ms, ok)
	}
	// 若又静默了 800ms，投影应自然加上这 800ms 等待
	ms2, ok := tr.projectMS(1000, base.Add(2200*time.Millisecond))
	if !ok || ms2 < 1250 || ms2 > 1450 {
		t.Fatalf("含 800ms 静默应投影 ≈1300ms: got %.1f ok=%v", ms2, ok)
	}
}

// capacityIn：按最近段斜率投影未来窗口可推进字节。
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
