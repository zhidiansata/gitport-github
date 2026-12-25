//go:build live

package engine

import (
	"go_downloader/internal/cache"
	"go_downloader/internal/status"
	"testing"
	"time"
)

// TestLiveEngine：对运行中的下载环境跑一次真实引擎（需要可用镜像）。
// 配合 `go test -tags live -run TestLiveEngine -timeout 15s` 使用：
// 超时时 Go 会打印全部 goroutine 栈，直接暴露卡点。
func TestLiveEngine(t *testing.T) {
	agg := status.NewAgg()
	mirrors, accel := []Mirror{{URL: "https://gh-proxy.org", On: true}}, 32
	url := "https://raw.githubusercontent.com/octocat/Hello-World/master/README?token=1"
	sources := collectSources(url, mirrors)
	cs := &cancelState{requeue: make(chan cache.Span, 4096)}
	cs.aliveWorkers.Store(int64(len(sources)))
	probe := &probeState{}
	bell := make(chan struct{}, 1)
	eng := &Engine{
		url: url, saveDir: t.TempDir(), exeDir: t.TempDir(), accelThreads: accel,
		agg: agg,
		cs:  cs, probe: probe, bell: bell,
	}
	for _, s := range sources {
		eng.robots = append(eng.robots, spawnRobot(s.label, s.kind, eng.saveDir, cs, probe, agg, bell))
	}
	coreDone := make(chan error, 1)
	go func() { coreDone <- eng.Run() }()
	select {
	case err := <-coreDone:
		t.Logf("核心退出: %v", err)
	case <-time.After(12 * time.Second):
		t.Logf("12s 未退出——看 goroutine 转储")
		<-time.After(30 * time.Second) // 等 -timeout 15s 打栈
	}
}
