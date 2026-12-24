// 终端仪表盘：Bubble Tea TUI（250ms 一刷，只读快照）+ plain 滚动日志 + json 行三种模式。
// 界面 = 状态快照的纯函数，不碰下载核心。
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

type tickMsg time.Time

// 样式。
var (
	titleStyle = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("205"))
	okStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("42"))
	warnStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("214"))
	dimStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("241"))
	labelStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("39")).Bold(true)
	barStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("42"))
	barRest    = lipgloss.NewStyle().Foreground(lipgloss.Color("238"))
	boxStyle   = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("240")).
			Padding(0, 1)
)

func uiTickCmd() tea.Cmd {
	return tea.Tick(250*time.Millisecond, func(t time.Time) tea.Msg { return tickMsg(t) })
}

// uiModel：TUI 状态模型。
type uiModel struct {
	agg    *Agg
	snap   Snapshot
	cancel func()
	hold   bool
	width  int
}

func (m uiModel) Init() tea.Cmd { return uiTickCmd() }

func (m uiModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tickMsg:
		m.snap = m.agg.Snapshot()
		if m.snap.Finished {
			if !m.hold {
				return m, tea.Quit
			}
			return m, uiTickCmd() // --hold：停留在汇总页等按键
		}
		return m, uiTickCmd()
	case tea.KeyMsg:
		if m.snap.Finished && m.hold {
			return m, tea.Quit // 汇总页任意键退出
		}
		switch msg.String() {
		case "q", "esc", "ctrl+c":
			m.cancel() // 取消下载（核心随后收尾），界面退出
			return m, tea.Quit
		}
	case tea.WindowSizeMsg:
		m.width = msg.Width
	}
	return m, nil
}

// fmtBytes：字节人性化（1.82 GB / 620 MB / 512 KB）。
func fmtBytes(n uint64) string {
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

func fmtSpeed(bps uint64) string { return fmtBytes(bps) + "/s" }

func fmtDur(d time.Duration) string {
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
	return barStyle.Render(strings.Repeat("█", f)) + barRest.Render(strings.Repeat("░", w-f))
}

func (m uiModel) View() string {
	s := m.snap
	w := m.width - 4
	if w < 60 {
		w = 60
	}
	if w > 100 {
		w = 100
	}
	var b strings.Builder

	// 头部
	stage := s.Stage
	stageView := dimStyle.Render(stage)
	if s.Finished && s.Err == "" {
		stageView = okStyle.Render("✅ " + stage)
	} else if s.Finished {
		stageView = warnStyle.Render("❌ " + stage)
	}
	b.WriteString(titleStyle.Render("GODL 下载引擎") + "  " + stageView +
		dimStyle.Render(fmt.Sprintf("  %s", fmtDur(s.Elapsed))))
	b.WriteString("\n")

	// 文件与总量
	name := s.FileName
	if name == "" {
		name = s.URL
	}
	b.WriteString(labelStyle.Render("文件 ") + truncate(name, w-6) + "\n")
	pct := 0.0
	if s.Total > 0 {
		pct = float64(s.Done) / float64(s.Total) * 100
	}
	b.WriteString(fmt.Sprintf("大小 %s / %s   %s %5.1f%%\n",
		dimStyle.Render(fmtBytes(s.Done)), dimStyle.Render(fmtBytes(s.Total)),
		bar(pct, w-24), pct))
	// 速度行
	eta := "--:--"
	if s.SpeedBps > 0 && s.Total > s.Done {
		eta = fmtDur(time.Duration(float64(s.Total-s.Done) / float64(s.SpeedBps) * float64(time.Second)))
	}
	chans := 0
	for _, sv := range s.Sources {
		chans += sv.ChanCount
	}
	b.WriteString(fmt.Sprintf("速度 %s   平均 %s   剩余 %s   来源 %d   通道 %d\n",
		okStyle.Render(fmtSpeed(s.SpeedBps)), dimStyle.Render(fmtSpeed(s.AvgBps)), eta,
		len(s.Sources), chans))

	// 来源总览
	b.WriteString("\n" + labelStyle.Render("── 来源 ──────────────────────────────") + "\n")
	if len(s.Sources) == 0 {
		b.WriteString(dimStyle.Render("  （建连中…）") + "\n")
	}
	for _, sv := range s.Sources {
		state := okStyle.Render("下载中")
		if sv.Reason != "" {
			state = warnStyle.Render(sv.Reason)
		}
		if !sv.Alive && sv.Reason == "" {
			state = dimStyle.Render("待机")
		}
		b.WriteString(fmt.Sprintf("  %-24s %s  %10s/s  %s / %s\n",
			truncate(sv.Label, 24), state, fmtBytes(sv.SpeedBps),
			fmtBytes(sv.Done), fmtBytes(sv.Want)))
		// 通道明细（每来源最多列 6 条）
		for i, cv := range sv.Chans {
			if i >= 6 {
				b.WriteString(dimStyle.Render(fmt.Sprintf("      … 还有 %d 条通道\n", len(sv.Chans)-6)))
				break
			}
			st := dimStyle.Render(cv.State)
			if cv.State == "busy" {
				st = okStyle.Render("busy")
			}
			b.WriteString(dimStyle.Render(fmt.Sprintf("      通道#%-3d %s [%d,%d) 剩 %s\n",
				cv.ID, st, cv.Span.Start, cv.Span.End, fmtBytes(cv.InFlight))))
		}
	}

	// 事件日志
	b.WriteString("\n" + labelStyle.Render("── 事件 ──────────────────────────────") + "\n")
	evs := s.Events
	start := 0
	if len(evs) > 8 {
		start = len(evs) - 8
	}
	for _, e := range evs[start:] {
		b.WriteString(dimStyle.Render(e.At.Format("15:04:05")) + fmt.Sprintf(" [%s] %s\n", e.Tag, e.Text))
	}

	// 收尾汇总
	if s.Finished {
		b.WriteString("\n")
		if s.Err == "" {
			avg := "—"
			if s.AvgBps > 0 {
				avg = fmtSpeed(s.AvgBps)
			}
			b.WriteString(okStyle.Render(fmt.Sprintf("✅ 完成  %s  总耗时 %s  平均 %s",
				fmtBytes(s.Done), fmtDur(s.Elapsed), avg)) + "\n")
			if m.hold {
				b.WriteString(dimStyle.Render("按任意键退出") + "\n")
			}
		} else {
			b.WriteString(warnStyle.Render("❌ 失败: "+s.Err) + "\n")
			if m.hold {
				b.WriteString(dimStyle.Render("按任意键退出") + "\n")
			}
		}
	} else {
		b.WriteString("\n" + dimStyle.Render("q 取消并退出  ·  250ms 刷新") + "\n")
	}

	return boxStyle.Render(b.String())
}

func truncate(s string, w int) string {
	r := []rune(s)
	if len(r) <= w {
		return s
	}
	if w < 2 {
		w = 2
	}
	return string(r[:w-2]) + "…"
}

// runTUI：TUI 模式（阻塞到界面退出；界面退出后取消/等待核心收尾）。
func runTUI(agg *Agg, cancelFn func(), hold bool) {
	m := uiModel{agg: agg, cancel: cancelFn, hold: hold, width: 100}
	p := tea.NewProgram(m, tea.WithAltScreen())
	_, _ = p.Run()
}

// runPlain：滚动日志模式（stderr 事件流 + 单行进度）。
func runPlain(agg *Agg, coreDone <-chan error, cancelFn func()) error {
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
				fmt.Fprintf(os.Stderr, "\r%s %5.1f%%  %s/s   ", bar(pct, 30), pct, fmtBytes(s.SpeedBps))
			}
		}
	}
	fmt.Fprint(os.Stderr, "\r"+strings.Repeat(" ", 60)+"\r")
	return result
}

// runJSON：JSON Lines 模式（stdout 每拍一帧快照，供别的程序读）。
func runJSON(agg *Agg, coreDone <-chan error, cancelFn func()) error {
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
