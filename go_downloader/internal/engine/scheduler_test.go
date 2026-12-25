// 纯逻辑单测：区间均分与对账扣减。
// 从 src/tests/server/mitm/download_*.rs 逐条搬运（口径一致）。
package engine

import (
	"go_downloader/internal/cache"
	"testing"
	"time"
)

func spansEq(a, b []cache.Span) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// 片数 = 通道数，不是固定大小；12 通道切 12 片、首尾相接、总量守恒。
func TestSpansSplitByChannelCount(t *testing.T) {
	total := uint64(132_861_859)
	channels := 12
	spans := planSpansWithHead(total, channels, 0)
	if len(spans) != channels {
		t.Fatalf("片数必须等于通道数: %d != %d", len(spans), channels)
	}
	if spans[0].Start != 0 || spans[len(spans)-1].End != total {
		t.Fatalf("首片起点/末片终点错: %+v", spans)
	}
	for i := 1; i < len(spans); i++ {
		if spans[i].Start != spans[i-1].End {
			t.Fatalf("片之间不能缺口/重叠: %+v", spans[i-1:i+1])
		}
	}
	var covered uint64
	for _, s := range spans {
		covered += s.End - s.Start
	}
	if covered != total {
		t.Fatalf("总量守恒失败: %d != %d", covered, total)
	}
	chunk := total / uint64(channels)
	if total%uint64(channels) != 0 && spans[0].End-spans[0].Start != chunk+1 {
		t.Fatalf("每片大小 = ceil(total/channels): %d", spans[0].End-spans[0].Start)
	}
}

// 单通道一片吃下全部；来源多于字节时跳过空区间。
func TestSpansOneChannelOneSpanAndSkipEmpty(t *testing.T) {
	if got := planSpansWithHead(500_000, 1, 0); !spansEq(got, []cache.Span{{Start: 0, End: 500_000}}) {
		t.Fatalf("单通道应一片吃下全部: %+v", got)
	}
	got := planSpansWithHead(1000, 4, 0)
	if len(got) != 4 {
		t.Fatalf("1000B 4 通道应 4 片: %+v", got)
	}
	if got := planSpansWithHead(3, 4, 0); len(got) != 3 {
		t.Fatalf("3B 4 通道应 3 片（空区间跳过）: %+v", got)
	}
}

// 首片必须盖住探路已落盘的 [0,head)。
func TestPlanWithHeadCoversPrefix(t *testing.T) {
	got := planSpansWithHead(1000, 3, 250)
	if got[0].Start != 0 {
		t.Fatalf("首片起点必须拨回 0: %+v", got)
	}
	if !spansEq(got, []cache.Span{{Start: 0, End: 500}, {Start: 500, End: 750}, {Start: 750, End: 1000}}) {
		t.Fatalf("首片应盖住 250B 探路量: %+v", got)
	}
}

// splitSpan：每片 ≤ max 且总量守恒。
func TestSplitSpanCapsPieceSize(t *testing.T) {
	got := splitSpan(cache.Span{Start: 0, End: 10_000_000}, 1_000_000)
	var covered uint64
	for i, s := range got {
		if s.End-s.Start > 1_000_000 {
			t.Fatalf("片 %d 超上限: %+v", i, s)
		}
		if i > 0 && s.Start != got[i-1].End {
			t.Fatalf("片不连续: %+v", got[i-1:i+1])
		}
		covered += s.End - s.Start
	}
	if covered != 10_000_000 || got[0].Start != 0 || got[len(got)-1].End != 10_000_000 {
		t.Fatalf("总量守恒失败: %d", covered)
	}
}

// splitSpansEven：q=S/n 整除，每片 q 或 q+1，总量守恒。
func TestSplitSpansEvenUniformFormula(t *testing.T) {
	tails := []cache.Span{{Start: 100, End: 1100}} // 1000B 拆 4 片 → 250×4
	got := splitSpansEven(tails, 4)
	if len(got) != 4 {
		t.Fatalf("应拆 4 片: %+v", got)
	}
	for _, s := range got {
		if s.End-s.Start != 250 {
			t.Fatalf("均匀拆分每片应 250: %+v", got)
		}
	}
	if got[0].Start != 100 || got[3].End != 1100 {
		t.Fatalf("片应落在原区间内: %+v", got)
	}
	// 两段尾巴不跨界。
	tails2 := []cache.Span{{Start: 0, End: 300}, {Start: 1000, End: 1300}}
	got2 := splitSpansEven(tails2, 2)
	for _, s := range got2 {
		if s.Start >= 300 && s.Start < 1000 {
			t.Fatalf("片不得跨原区间缺口: %+v", got2)
		}
	}
	total := uint64(0)
	for _, s := range got2 {
		total += s.End - s.Start
	}
	if total != 600 {
		t.Fatalf("总量守恒: %d", total)
	}
}

// unowned：从缺口里扣掉有人管的区间。
func TestUnownedKeepsOnlyNobodyOwns(t *testing.T) {
	gaps := []cache.Span{{Start: 0, End: 1000}}
	owned := []cache.Span{{Start: 200, End: 400}, {Start: 600, End: 700}}
	got := unowned(gaps, owned)
	want := []cache.Span{{Start: 0, End: 200}, {Start: 400, End: 600}, {Start: 700, End: 1000}}
	if !spansEq(got, want) {
		t.Fatalf("unowned 错: got %+v want %+v", got, want)
	}
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

// 新建通道扩容资格：同源停滞/冷启动禁扩容，无同源通道给中性兜底，健康时借用最优 trace。
func TestNewChanECT(t *testing.T) {
	base := time.Now().Add(-2 * time.Second)
	trHealthy := mkTrace(
		pt(0, 0, base), pt(200, 400, base), pt(400, 800, base),
		pt(600, 1200, base), pt(800, 1600, base),
	)
	trCold := mkTrace(pt(0, 0, base), pt(100, 200, base))
	trStalled := mkTrace(
		pt(0, 0, base), pt(200, 400, base), pt(400, 800, base),
		pt(600, 1200, base), pt(800, 1600, base),
	)
	now := base.Add(800 * time.Millisecond)
	rep := &RobotReport{Label: "src"}

	// 无同源通道：中性兜底允许入场
	ect, ok := newChanECT(rep, 1<<20, now, 0)
	if !ok || ect <= 0 {
		t.Fatalf("无同源通道应给中性兜底: ect=%.1f ok=%v", ect, ok)
	}
	// 现有通道样本未成形：禁扩容
	rep.Chans = []ChanReport{{State: chanIdle, Trace: trCold}}
	if _, ok := newChanECT(rep, 1<<20, now, 0); ok {
		t.Fatal("现有通道未攒够样本时不应扩容")
	}
	// 健康通道：借用其 trace 并允许扩容
	rep.Chans = []ChanReport{{State: chanIdle, Trace: trHealthy}}
	ect, ok = newChanECT(rep, 1<<20, now, 0)
	if !ok || ect <= 0 {
		t.Fatalf("健康同源通道应允许扩容: ect=%.1f ok=%v", ect, ok)
	}
	// 停滞通道：禁扩容
	rep.Chans = []ChanReport{{State: chanBusy, Trace: trStalled}}
	if _, ok := newChanECT(rep, 1<<20, base.Add(2500*time.Millisecond), 0); ok {
		t.Fatal("同源通道停滞时不应扩容")
	}
}
