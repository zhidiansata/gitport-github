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

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

// 新建通道扩容资格：同源停滞/冷启动禁扩容，无同源通道给中性兜底，健康时借用最优 trace。
func TestNewStreamECT(t *testing.T) {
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
	rep := &RobotReport{Label: "src", Ready: true}

	// 无同源通道：中性兜底允许入场
	ect, ok := newStreamECT(rep, 1<<20, now, 0)
	if !ok || ect <= 0 {
		t.Fatalf("无同源通道应给中性兜底: ect=%.1f ok=%v", ect, ok)
	}
	// 现有样本未成形：h2 开新流成本极低，给中性兜底允许入场
	rep.Chans = []ChanReport{{State: chanIdle, Trace: trCold}}
	if _, ok := newStreamECT(rep, 1<<20, now, 0); !ok {
		t.Fatal("样本未成形时应给中性兜底允许开新流")
	}
	// 健康通道：借用其 trace 并允许扩容
	rep.Chans = []ChanReport{{State: chanIdle, Trace: trHealthy}}
	ect, ok = newStreamECT(rep, 1<<20, now, 0)
	if !ok || ect <= 0 {
		t.Fatalf("健康同源通道应允许扩容: ect=%.1f ok=%v", ect, ok)
	}
	// 停滞通道：禁扩容
	rep.Chans = []ChanReport{{State: chanBusy, Trace: trStalled}}
	if _, ok := newStreamECT(rep, 1<<20, base.Add(2500*time.Millisecond), 0); ok {
		t.Fatal("同源通道停滞时不应扩容")
	}
}

// 上限只数在途流，且由 settings 的 accelThreads 决定；待机流不占槽。
func TestPickDispatchTargetInFlightCap(t *testing.T) {
	now := time.Now()
	rep := &RobotReport{
		Label: "src", Ready: true,
		Chans: []ChanReport{{State: chanBusy}, {State: chanBusy}},
	}
	reports := []*RobotReport{rep}
	// 在途 2 条，上限 2：禁止开新流
	if got := pickDispatchTarget(reports, now, 1<<20, 2, nil, nil); got != nil {
		t.Fatalf("在途已达上限时不应开新流: %+v", got)
	}
	// 上限 3：允许开新流
	got := pickDispatchTarget(reports, now, 1<<20, 3, nil, nil)
	if got == nil || !got.newChan {
		t.Fatalf("上限有余量时应开新流: %+v", got)
	}
	// 追加 5 条待机流：待机可直接接片，不计入全局在途上限，仍允许开新流
	for i := 0; i < 5; i++ {
		rep.Chans = append(rep.Chans, ChanReport{State: chanIdle})
	}
	if got := pickDispatchTarget(reports, now, 1<<20, 3, nil, nil); got == nil || !got.newChan {
		t.Fatalf("待机流不应占在途槽位: %+v", got)
	}
}
