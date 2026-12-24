//go:build live

package main

import (
	"testing"
	"time"
)

// TestLiveEngine：对运行中的主程序跑一次真实引擎（需要 7820 在线）。
// 配合 `go test -tags live -run TestLiveEngine -timeout 15s` 使用：
// 超时时 Go 会打印全部 goroutine 栈，直接暴露卡点。
func TestLiveEngine(t *testing.T) {
	agg := NewAgg()
	mirrors, accel := loadSettings(`D:\Source_Code\Rust\gitport-github\dist\settings.json`)
	content := loadContentList(`D:\Source_Code\Rust\gitport-github\dist\routes.json`)
	url := "https://raw.githubusercontent.com/octocat/Hello-World/master/README?token=1"
	sources := collectSources(url, mirrors)
	cs := &cancelState{}
	cs.aliveWorkers.Store(int64(len(sources)))
	probe := &probeState{}
	bell := make(chan struct{}, 1)
	eng := &engine{
		url: url, saveDir: t.TempDir(), accelThreads: accel,
		agg: agg, svcAddr: "127.0.0.1:7820", isContent: content.isContent,
		cs: cs, probe: probe, bell: bell,
	}
	for _, s := range sources {
		eng.robots = append(eng.robots, spawnRobot(s.label, s.kind, eng.saveDir, cs, probe, agg, "127.0.0.1:7820", content.isContent, bell))
	}
	coreDone := make(chan error, 1)
	go func() { coreDone <- eng.run() }()
	select {
	case err := <-coreDone:
		t.Logf("核心退出: %v", err)
	case <-time.After(12 * time.Second):
		t.Logf("12s 未退出——看 goroutine 转储")
		<-time.After(30 * time.Second) // 等 -timeout 15s 打栈
	}
}
