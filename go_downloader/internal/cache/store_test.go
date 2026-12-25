// 覆盖表：绝对位置写 + 重叠幂等 + haveFrom 续传点。
package cache

import (
	"path/filepath"
	"testing"
)

// 覆盖表：绝对位置写 + 重叠幂等 + haveFrom 续传点（覆盖必须从片起点起算）。
// 用全局 TheStore：PartPath()/Publish() 都按它解析（包内测试串行，无竞争）。
func TestCacheWriteAtCoverage(t *testing.T) {
	dir := t.TempDir()
	s := &TheStore
	s.Begin(dir)
	defer s.Seal()
	if err := s.Open(1000); err != nil {
		t.Fatal(err)
	}
	n, err := s.WriteAt(100, []byte("0123456789"))
	if err != nil || n != 10 {
		t.Fatalf("首写: %d %v", n, err)
	}
	// 重复写同段：新盖住 = 0。
	if n, _ := s.WriteAt(105, []byte("56789")); n != 0 {
		t.Fatalf("重复写应计 0: %d", n)
	}
	// 骑缝写：新盖住的才算。
	if n, _ := s.WriteAt(95, []byte("5678901234")); n != 5 {
		t.Fatalf("骑缝写应计 5: %d", n)
	}
	// haveFrom 语义：覆盖必须从起点起算——[95,110) 从 0 起算没有、从 95 起算是 15。
	if got := s.HaveFrom(0, 1000); got != 0 {
		t.Fatalf("覆盖不从 0 起算应得 0: %d", got)
	}
	if got := s.HaveFrom(95, 1000); got != 15 {
		t.Fatalf("从 95 起连续覆盖到 110: %d", got)
	}
	// 越界拒绝。
	if _, err := s.WriteAt(995, make([]byte, 10)); err == nil {
		t.Fatal("越界写应拒绝")
	}
	// 收尾：未盖满拒绝。
	if _, err := s.Finish(filepath.Join(dir, "out.bin")); err == nil {
		t.Fatal("未盖满应拒绝收尾")
	}
	// 补齐两段缺口后应恰为一段 [0,1000)。
	if _, err := s.WriteAt(0, make([]byte, 95)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteAt(110, make([]byte, 890)); err != nil {
		t.Fatal(err)
	}
	if !s.IsComplete() {
		t.Fatal("应已盖满")
	}
	if len(s.Gaps()) != 0 {
		t.Fatalf("不应有缺口: %+v", s.Gaps())
	}
	if _, err := s.Finish(filepath.Join(dir, "out.bin")); err != nil {
		t.Fatalf("收尾: %v", err)
	}
	if !FileExists(filepath.Join(dir, "out.bin")) {
		t.Fatal("发布文件应存在")
	}
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}
