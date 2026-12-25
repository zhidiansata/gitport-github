// 输出模式：plain 滚动日志（事件流 + 单行进度）与 json 行（每拍一帧快照，供程序读）。
// 不画全屏 TUI——总进度在主程序 WebUI 看，手动跑 CLI 时用 plain 看明细日志。
package status

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// FmtBytes：字节人性化（1.82 GB / 620 MB / 512 KB）。
func FmtBytes(n uint64) string {
	const k = 1024
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GB", float64(n)/k/k/k)
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MB", float64(n)/k/k)
	case n >= 1<<10:
		return fmt.Sprintf("%.2f KB", float64(n)/k)
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func FmtSpeed(bps uint64) string { return FmtBytes(bps) + "/s" }

func FmtDur(d time.Duration) string {
	d = d.Round(time.Second)
	m := int(d / time.Minute)
	s := int(d / time.Second % 60)
	return fmt.Sprintf("%02d:%02d", m, s)
}

// bar：进度条（█ 填充 + ░ 空档）。
func bar(pct float64, w int) string {
	if w < 4 {
		w = 4
	}
	f := int(pct / 100 * float64(w))
	if f > w {
		f = w
	}
	if f < 0 {
		f = 0
	}
	return strings.Repeat("█", f) + strings.Repeat("░", w-f)
}

// RunPlain：滚动日志模式（stderr 事件流 + 单行进度）。
func RunPlain(agg *Agg, coreDone <-chan error) error {
	last := 0
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var result error
	got := false
	for !got {
		select {
		case result = <-coreDone:
			got = true
			// 核心收尾后再把残余事件打完（失败太快时事件可能还没轮到打）。
			for _, e := range agg.EventsSince(last) {
				fmt.Fprintf(os.Stderr, "%s [%s] %s\n", e.At.Format("15:04:05"), e.Tag, e.Text)
			}
		case <-ticker.C:
			for _, e := range agg.EventsSince(last) {
				last = e.Seq
				fmt.Fprintf(os.Stderr, "%s [%s] %s\n", e.At.Format("15:04:05"), e.Tag, e.Text)
			}
			s := agg.Snapshot()
			if s.Total > 0 && !s.Finished {
				pct := float64(s.Done) / float64(s.Total) * 100
				fmt.Fprintf(os.Stderr, "\r%s %5.1f%%  %s/s   ", bar(pct, 30), pct, FmtBytes(s.SpeedBps))
			}
		}
	}
	fmt.Fprint(os.Stderr, "\r"+strings.Repeat(" ", 60)+"\r")
	return result
}

// RunJSON：JSON Lines 模式（stdout 每拍一帧快照，供别的程序读）。
func RunJSON(agg *Agg, coreDone <-chan error) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var result error
	got := false
	for !got {
		select {
		case result = <-coreDone:
			got = true
		case <-ticker.C:
			s := agg.Snapshot()
			if b, err := json.Marshal(s); err == nil {
				fmt.Println(string(b))
			}
		}
	}
	return result
}
