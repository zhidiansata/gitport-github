// 纯逻辑单测：区间均分、对账扣减、Content-Range/文件名解析、meter 斜率与折弯。
// 从 src/tests/server/mitm/download_*.rs 逐条搬运（口径一致）。
package main

import (
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func spansEq(a, b []spanT) bool {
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
	if got := planSpansWithHead(500_000, 1, 0); !spansEq(got, []spanT{{0, 500_000}}) {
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
	if !spansEq(got, []spanT{{0, 500}, {500, 750}, {750, 1000}}) {
		t.Fatalf("首片应盖住 250B 探路量: %+v", got)
	}
}

// splitSpan：每片 ≤ max 且总量守恒。
func TestSplitSpanCapsPieceSize(t *testing.T) {
	got := splitSpan(spanT{0, 10_000_000}, 1_000_000)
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
	tails := []spanT{{100, 1100}} // 1000B 拆 4 片 → 250×4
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
	tails2 := []spanT{{0, 300}, {1000, 1300}}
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
	gaps := []spanT{{0, 1000}}
	owned := []spanT{{200, 400}, {600, 700}}
	got := unowned(gaps, owned)
	want := []spanT{{0, 200}, {400, 600}, {700, 1000}}
	if !spansEq(got, want) {
		t.Fatalf("unowned 错: got %+v want %+v", got, want)
	}
}

// parseContentRange：bytes a-b/total；`*` 总长；非 bytes 单元拒绝。
func TestParseContentRange(t *testing.T) {
	s, e, total, ok := parseContentRange("bytes 100-199/1000")
	if !ok || s != 100 || e != 199 || total == nil || *total != 1000 {
		t.Fatalf("解析错: %d %d %v %v", s, e, total, ok)
	}
	s, e, total, ok = parseContentRange("bytes 0-0/*")
	if !ok || s != 0 || e != 0 || total != nil {
		t.Fatalf("总长 * 应为 nil: %v", total)
	}
	if _, _, _, ok := parseContentRange("items 1-2/10"); ok {
		t.Fatal("非 bytes 单元应拒绝")
	}
}

// totalOf：206 看 Content-Range，200 看 Content-Length。
func TestTotalOf(t *testing.T) {
	resp := &http.Response{Header: http.Header{}}
	resp.Header.Set("Content-Range", "bytes 0-99/12345")
	if got := totalOf(resp); got != 12345 {
		t.Fatalf("Content-Range 总长: %d", got)
	}
	resp2 := &http.Response{Header: http.Header{}}
	resp2.Header.Set("Content-Length", "777")
	if got := totalOf(resp2); got != 777 {
		t.Fatalf("Content-Length 总长: %d", got)
	}
}

// dispositionName：服务器名优先、去路径、RFC5987 解码（mime 包行为）。
func TestDispositionName(t *testing.T) {
	h := http.Header{}
	h.Set("Content-Disposition", `attachment; filename="setup.exe"`)
	if got := dispositionName(h); got != "setup.exe" {
		t.Fatalf("filename: %q", got)
	}
	h2 := http.Header{}
	h2.Set("Content-Disposition", `attachment; filename*=UTF-8''%E5%A5%BD%E5%8E%8B%E7%BC%A9.zip`)
	if got := dispositionName(h2); got != "好压缩.zip" {
		t.Fatalf("filename* 应解码: %q", got)
	}
	h3 := http.Header{}
	h3.Set("Content-Disposition", `attachment; filename="a/b/evil.exe"`)
	if got := dispositionName(h3); got != "evil.exe" {
		t.Fatalf("应只留最后一段: %q", got)
	}
}

// fileNameOf：剥查询串、只留最后一段、空名兜底。
func TestFileNameOf(t *testing.T) {
	cases := map[string]string{
		"https://x.com/a/b/file.zip?token=1": "file.zip",
		"https://x.com/":                     "download.bin",
		"bare.bin":                           "bare.bin",
	}
	for in, want := range cases {
		if got := fileNameOf(in); got != want {
			t.Fatalf("fileNameOf(%q) = %q, want %q", in, got, want)
		}
	}
}

// hasToken：token/sig/expires 查询串 = 私有链接。
func TestHasToken(t *testing.T) {
	if !hasToken("https://x.com/f.zip?token=abc") || !hasToken("https://x.com/f.zip?X-Amz-Signature=1") {
		t.Fatal("带凭据应判 true")
	}
	if hasToken("https://x.com/f.zip") || hasToken("https://x.com/f.zip?q=1") {
		t.Fatal("无凭据应判 false")
	}
}

// meter.recentRate：窗口首尾累计相减 ÷ 跨度；样本不足不预测。
func TestMeterRecentRateIsWindowSlope(t *testing.T) {
	now := time.Now()
	m := &meter{t0: now.Add(-2 * time.Second)}
	m.samples = []sample{
		{now.Add(-1500 * time.Millisecond), 0},
		{now.Add(-1000 * time.Millisecond), 100},
		{now.Add(-500 * time.Millisecond), 300},
		{now, 500},
	}
	r := m.recentRate()
	if r == nil || abs(*r-333.33) > 5 {
		t.Fatalf("窗口斜率 ≈333 B/s: %v", r)
	}
	m2 := &meter{t0: now, samples: []sample{{now, 100}}}
	if m2.recentRate() != nil {
		t.Fatal("单样本不预测")
	}
}

// meter.bent：前后半段斜率比 <0.5 = 折弯；匀速/加速/样本不足不弯。
func TestMeterBentDetectsSlowdown(t *testing.T) {
	mk := func(pts ...sample) *meter { return &meter{t0: pts[0].at, samples: pts} }
	now := time.Now()
	steady := mk(
		sample{now.Add(-1500 * time.Millisecond), 0},
		sample{now.Add(-1000 * time.Millisecond), 500},
		sample{now.Add(-500 * time.Millisecond), 1000},
		sample{now, 1500},
	)
	if steady.bent() {
		t.Fatal("匀速线不弯")
	}
	bent := mk(
		sample{now.Add(-1500 * time.Millisecond), 0},
		sample{now.Add(-1000 * time.Millisecond), 1500},
		sample{now.Add(-500 * time.Millisecond), 1520},
		sample{now, 1530},
	)
	if !bent.bent() {
		t.Fatal("后半变缓应判折弯")
	}
	faster := mk(
		sample{now.Add(-1500 * time.Millisecond), 0},
		sample{now.Add(-1000 * time.Millisecond), 100},
		sample{now.Add(-500 * time.Millisecond), 900},
		sample{now, 1500},
	)
	if faster.bent() {
		t.Fatal("加速线不弯")
	}
	few := mk(sample{now.Add(-800 * time.Millisecond), 0}, sample{now, 500})
	if few.bent() {
		t.Fatal("样本 <4 不判")
	}
}

// 覆盖表：绝对位置写 + 重叠幂等 + haveFrom 续传点（覆盖必须从片起点起算）。
// 用全局 theStore：partPath()/publish() 都按它解析（包内测试串行，无竞争）。
func TestCacheWriteAtCoverage(t *testing.T) {
	dir := t.TempDir()
	s := &theStore
	s.begin(dir)
	defer s.seal()
	if err := s.open(1000); err != nil {
		t.Fatal(err)
	}
	n, err := s.writeAt(100, []byte("0123456789"))
	if err != nil || n != 10 {
		t.Fatalf("首写: %d %v", n, err)
	}
	// 重复写同段：新盖住 = 0。
	if n, _ := s.writeAt(105, []byte("56789")); n != 0 {
		t.Fatalf("重复写应计 0: %d", n)
	}
	// 骑缝写：新盖住的才算。
	if n, _ := s.writeAt(95, []byte("5678901234")); n != 5 {
		t.Fatalf("骑缝写应计 5: %d", n)
	}
	// haveFrom 语义：覆盖必须从起点起算——[95,110) 从 0 起算没有、从 95 起算是 15。
	if got := s.haveFrom(0, 1000); got != 0 {
		t.Fatalf("覆盖不从 0 起算应得 0: %d", got)
	}
	if got := s.haveFrom(95, 1000); got != 15 {
		t.Fatalf("从 95 起连续覆盖到 110: %d", got)
	}
	// 越界拒绝。
	if _, err := s.writeAt(995, make([]byte, 10)); err == nil {
		t.Fatal("越界写应拒绝")
	}
	// 收尾：未盖满拒绝。
	if _, err := s.finish(filepath.Join(dir, "out.bin")); err == nil {
		t.Fatal("未盖满应拒绝收尾")
	}
	// 补齐两段缺口后应恰为一段 [0,1000)。
	if _, err := s.writeAt(0, make([]byte, 95)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.writeAt(110, make([]byte, 890)); err != nil {
		t.Fatal(err)
	}
	if !s.isComplete() {
		t.Fatal("应已盖满")
	}
	if len(s.gaps()) != 0 {
		t.Fatalf("不应有缺口: %+v", s.gaps())
	}
	if _, err := s.finish(filepath.Join(dir, "out.bin")); err != nil {
		t.Fatalf("收尾: %v", err)
	}
	if !fileExists(filepath.Join(dir, "out.bin")) {
		t.Fatal("发布文件应存在")
	}
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}
