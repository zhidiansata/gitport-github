// godl：独立多来源下载 CLI（Go 版 gitport 下载器）。
// 浏览器下载经主程序 --proxy-request <host> <path_and_query> 转交，本侧拼 URL；
// 纯镜像模式：只读 settings.json（镜像源 + 加速片数 + 默认下载目录），
// CLI 自己用 Go 标准 TLS + ALPN h2 直连镜像域名；
// 总进度每 250ms 推给主程序内存态（不落盘），明细日志只走 stdout（不落盘）；
// 多通道分段并发：探路 → 切片 → ECT 派发 → 加速器切尾 → 对账 → 绝对位置落盘 → 收尾。
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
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
	Handoff  bool   `json:"handoff"`
}

var statusHTTP = &http.Client{Timeout: 1 * time.Second}

// postStatus：把总进度快照推给主程序内存态（不落盘）；主程序没开或推送失败静默忽略，不影响下载。
func postStatus(endpoint string, st dlStatus) {
	b, err := json.Marshal(st)
	if err != nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("x-gitport-request", "1")
	resp, err := statusHTTP.Do(req)
	if err != nil {
		return
	}
	_ = resp.Body.Close()
}

// reorderArgs：把 flag 类参数提到位置参数前面——URL 放首位是主用法，
// 但 Go 的 flag 包遇到第一个非 flag 参数就停止解析。带值的 flag 连值一起搬，
// `--flag=value` 自带值单独搬，布尔 flag 单独搬。
func reorderArgs(argv []string) []string {
	valueFlags := map[string]bool{
		"-out": true, "--out": true, "-settings": true, "--settings": true,
		"-ui": true, "--ui": true, "-status-url": true, "--status-url": true,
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
	var outDir, settingsPath, uiMode, statusURL string
	var proxyReq bool
	flag.StringVar(&outDir, "out", "", "保存目录（默认 settings.json 的 downloadPath，空则当前目录）")
	flag.StringVar(&settingsPath, "settings", "", "settings.json 路径（默认 exe 同目录）")
	flag.StringVar(&uiMode, "ui", "plain", "输出模式: plain|json")
	flag.StringVar(&statusURL, "status-url", "http://127.0.0.1:7811/api/download/status", "总进度上报地址（主程序内存态，不落盘）")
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
		fmt.Fprintln(os.Stderr, "用法: godl <URL> [--out 目录] [--settings 路径] [--ui plain|json]")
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

	agg := NewAgg()

	// 来源收集：纯镜像，无可用镜像直接失败（不静默卡住）。
	sources := collectSources(url, mirrors)
	if len(sources) == 0 {
		fmt.Fprintln(os.Stderr, "❌ 没有可用镜像来源（检查 settings.json 的 workerMirrors）")
		os.Exit(1)
	}
	cs := &cancelState{}
	cs.aliveWorkers.Store(int64(len(sources)))
	probe := &probeState{}
	bell := make(chan struct{}, 1)
	eng := &engine{
		url: url, saveDir: outDir, accelThreads: accel,
		agg: agg,
		cs: cs, probe: probe, bell: bell,
	}
	for _, s := range sources {
		eng.robots = append(eng.robots, spawnRobot(s.label, s.kind, outDir, cs, probe, agg, bell))
	}
	cancelFn := func() {
		cs.cancel.Store(true)
		eng.bellNotify()
	}
	agg.Event("下载器", fmt.Sprintf("任务开始: %s → %s (%d 镜像来源)", url, outDir, len(sources)))

	// Ctrl+C 取消。
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		agg.Event("下载器", "收到中断信号, 取消任务")
		cancelFn()
	}()

	// 总进度快照：每 250ms 推给主程序内存态，结束后推终态再退出（全程不落盘）。
	statusStop := make(chan struct{})
	statusDone := make(chan struct{})
	go func() {
		defer close(statusDone)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		report := func() bool {
			s := agg.Snapshot()
			postStatus(statusURL, dlStatus{
				Done: totalDone.Load(), Total: s.Total, SpeedBps: s.SpeedBps,
				Stage: s.Stage, Error: s.Err, Finished: s.Finished,
				Handoff: proxyReq,
			})
			return s.Finished
		}
		for {
			if report() {
				return
			}
			select {
			case <-statusStop:
				report()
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
