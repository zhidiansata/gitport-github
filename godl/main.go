// godl：独立多来源下载 CLI（Go 版 gitport 下载器）。
// 浏览器下载经主程序 --proxy-request <host> <path_and_query> 转交，本侧拼 URL；
// 走主程序 7820 的 DLT1 裸 TCP 隧道（选 IP/竞速全在主程序侧），隧道上跑 utls TLS(ALPN h2) + h2；
// 只读 settings.json（镜像源 + 加速片数 + 默认下载目录），镜像带 SNI、GitHub 全系无 SNI；
// 总进度写 .cache/godl_status.json 给主程序 WebUI，明细日志写 .cache/godl.log；
// 多通道分段并发：探路 → 切片 → ECT 派发 → 加速器切尾 → 对账 → 绝对位置落盘 → 收尾。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// workerMirrorT：settings.json 的自定义镜像（on 缺省视为启用）。
type workerMirrorT struct {
	url      string
	template string
	on       bool
	invalid  bool
}

type appSettings struct {
	WorkerMirrors []struct {
		URL      string `json:"url"`
		On       *bool  `json:"on"`
		Template string `json:"template"`
		Invalid  bool   `json:"invalid"`
	} `json:"workerMirrors"`
	AccelThreads int    `json:"accelThreads"`
	DownloadPath string `json:"downloadPath"`
}

// loadSettings：读 settings.json（镜像 + 加速片数 + 默认下载目录）；缺省 = 无镜像、加速 32、无默认目录。
func loadSettings(path string) ([]workerMirrorT, int, string) {
	var mirrors []workerMirrorT
	accel := 32
	raw, err := os.ReadFile(path)
	if err != nil {
		return mirrors, accel, ""
	}
	var s appSettings
	if json.Unmarshal(raw, &s) != nil {
		return mirrors, accel, ""
	}
	for _, m := range s.WorkerMirrors {
		on := true
		if m.On != nil {
			on = *m.On
		}
		mirrors = append(mirrors, workerMirrorT{url: m.URL, template: m.Template, on: on, invalid: m.Invalid})
	}
	if s.AccelThreads > 0 {
		accel = s.AccelThreads
	}
	return mirrors, accel, s.DownloadPath
}

// exeDir：可执行文件所在目录（临时文件夹/默认配置位置）。
func exeDir() string {
	ex, err := os.Executable()
	if err != nil {
		return "."
	}
	return filepath.Dir(ex)
}

// dlStatus：给主程序 WebUI 的一行总进度快照。
type dlStatus struct {
	Done     uint64 `json:"done"`
	Total    uint64 `json:"total"`
	SpeedBps uint64 `json:"speed"`
	Stage    string `json:"stage"`
	Error    string `json:"error,omitempty"`
	Finished bool   `json:"finished"`
	Updated  int64  `json:"updated"`
}

// writeStatus：原子替换状态文件（WebUI 读到的一定是完整一帧）。
func writeStatus(path string, st dlStatus) {
	st.Updated = time.Now().UnixMilli()
	b, err := json.Marshal(st)
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}

// reorderArgs：把 flag 类参数提到位置参数前面——URL 放首位是主用法，
// 但 Go 的 flag 包遇到第一个非 flag 参数就停止解析。带值的 flag 连值一起搬，
// `--flag=value` 自带值单独搬，布尔 flag 单独搬。
func reorderArgs(argv []string) []string {
	valueFlags := map[string]bool{
		"-out": true, "--out": true, "-settings": true, "--settings": true,
		"-ui": true, "--ui": true,
		"-log": true, "--log": true,
	}
	var flags, positional []string
	for i := 0; i < len(argv); i++ {
		a := argv[i]
		if len(a) > 1 && a[0] == '-' {
			flags = append(flags, a)
			if strings.Contains(a, "=") {
				continue // 自带值
			}
			base := strings.TrimLeft(a, "-")
			if valueFlags["-"+base] || valueFlags["--"+base] {
				if i+1 < len(argv) {
					flags = append(flags, argv[i+1]) // 值跟旗走
					i++
				}
			}
		} else {
			positional = append(positional, a)
		}
	}
	return append(flags, positional...)
}

func main() {
	var outDir, settingsPath, uiMode, logPath, proxyAddr string
	var proxyReq bool
	flag.StringVar(&outDir, "out", "", "保存目录（默认 settings.json 的 downloadPath，空则当前目录）")
	flag.StringVar(&settingsPath, "settings", "", "settings.json 路径（默认 exe 同目录）")
	flag.StringVar(&proxyAddr, "proxy", "127.0.0.1:7820", "主程序下载通道服务地址（DLT1）")
	flag.StringVar(&uiMode, "ui", "plain", "输出模式: plain|json")
	flag.StringVar(&logPath, "log", "", "全量事件日志文件（默认 exe 同目录 .cache/godl.log，追加）")
	flag.BoolVar(&proxyReq, "proxy-request", false, "代理转交模式：位置参数为 <host> <path_and_query>，由本侧拼 URL")
	os.Args = append([]string{os.Args[0]}, reorderArgs(os.Args[1:])...)
	flag.Parse()
	var url string
	if proxyReq {
		if flag.NArg() != 2 || flag.Arg(0) == "" {
			fmt.Fprintln(os.Stderr, "代理转交模式用法: godl --proxy-request <host> <path_and_query>")
			os.Exit(2)
		}
		pq := flag.Arg(1)
		if pq != "" && !strings.HasPrefix(pq, "/") {
			pq = "/" + pq
		}
		url = "https://" + flag.Arg(0) + pq
	} else {
		url = flag.Arg(0)
	}
	if url == "" {
		fmt.Fprintln(os.Stderr, "用法: godl <URL> [--out 目录] [--proxy 主程序通道地址] [--settings 路径] [--ui plain|json] [--log 文件]")
		os.Exit(2)
	}
	if settingsPath == "" {
		settingsPath = filepath.Join(exeDir(), "settings.json")
	}
	mirrors, accel, defaultOut := loadSettings(settingsPath)
	if outDir == "" {
		outDir = defaultOut
	}
	if outDir == "" {
		outDir = "."
	}

	cacheDir := filepath.Join(exeDir(), ".cache")
	_ = os.MkdirAll(cacheDir, 0o755)
	statusPath := filepath.Join(cacheDir, "godl_status.json")
	if logPath == "" {
		logPath = filepath.Join(cacheDir, "godl.log")
	}

	agg := NewAgg()
	if f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err == nil {
		defer f.Close()
		agg.SetFileLog(func(text string) { fmt.Fprintln(f, text) })
	}

	// 来源收集：镜像 + 直连（带 token 只走直连）。
	sources := collectSources(url, mirrors)
	cs := &cancelState{}
	cs.aliveWorkers.Store(int64(len(sources)))
	probe := &probeState{}
	bell := make(chan struct{}, 1)
	eng := &engine{
		url: url, saveDir: outDir, accelThreads: accel,
		agg: agg, svcAddr: proxyAddr,
		cs: cs, probe: probe, bell: bell,
	}
	for _, s := range sources {
		eng.robots = append(eng.robots, spawnRobot(s.label, s.kind, outDir, cs, probe, agg, proxyAddr, bell))
	}
	cancelFn := func() {
		cs.cancel.Store(true)
		eng.bellNotify()
	}
	agg.Event("下载器", fmt.Sprintf("任务开始: %s → %s (%d 来源, %d 镜像)", url, outDir, len(sources), len(sources)-1))

	// Ctrl+C 取消。
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		agg.Event("下载器", "收到中断信号, 取消任务")
		cancelFn()
	}()

	// 总进度快照：每 250ms 写一次，结束后写终态再退出。
	statusStop := make(chan struct{})
	statusDone := make(chan struct{})
	go func() {
		defer close(statusDone)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			s := agg.Snapshot()
			writeStatus(statusPath, dlStatus{
				Done: totalDone.Load(), Total: s.Total, SpeedBps: s.SpeedBps,
				Stage: s.Stage, Error: s.Err, Finished: s.Finished,
			})
			if s.Finished {
				return
			}
			select {
			case <-statusStop:
				s = agg.Snapshot()
				writeStatus(statusPath, dlStatus{
					Done: totalDone.Load(), Total: s.Total, SpeedBps: s.SpeedBps,
					Stage: s.Stage, Error: s.Err, Finished: s.Finished,
				})
				return
			case <-ticker.C:
			}
		}
	}()

	var coreDone = make(chan error, 1)
	go func() {
		err := eng.run()
		if err != nil {
			agg.Finish(err.Error()) // 核心失败定局：输出模式据此收场
		}
		coreDone <- err
	}()

	mode := uiMode
	if mode == "auto" || mode == "tui" {
		mode = "plain"
	}
	var result error
	switch mode {
	case "json":
		result = runJSON(agg, coreDone)
	default:
		result = runPlain(agg, coreDone)
	}
	close(statusStop)
	<-statusDone

	// 汇总与退出码。
	snap := agg.Snapshot()
	fmt.Println()
	if snap.Err != "" {
		fmt.Fprintf(os.Stderr, "❌ 失败: %s\n", snap.Err)
		os.Exit(1)
	}
	if result != nil && snap.Stage != "已取消" {
		fmt.Fprintf(os.Stderr, "❌ 失败: %v\n", result)
		os.Exit(1)
	}
	if snap.Stage == "已取消" {
		fmt.Fprintln(os.Stderr, "已取消，临时目录已清理。")
		os.Exit(130)
	}
	avg := "—"
	if snap.AvgBps > 0 {
		avg = fmtSpeed(snap.AvgBps)
	}
	fmt.Printf("✅ 完成  %s  总耗时 %s  平均 %s\n", fmtBytes(snap.Done), fmtDur(snap.Elapsed), avg)
}
