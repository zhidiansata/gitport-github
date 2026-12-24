// 分片落盘账本：探到总长后预分配等长临时文件，每帧按文件绝对位置直接写（幂等，重复下同一段无副作用）；
// 覆盖表记录已落盘区间（升序、互不相接），完成与否只看是否盖满。对齐 src/server/mitm/download/cache.rs。
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const partName = "download.part"

// spanT：字节区间 [Start, End)。
type spanT struct {
	Start uint64
	End   uint64
}

type cacheStore struct {
	mu           sync.Mutex
	dir          string
	file         *os.File
	total        uint64
	covered      []spanT // 升序、互不相接、互不重叠
	coveredBytes uint64
	sealed       bool
}

// theStore：单任务进程一份全局账本。
var theStore cacheStore

func tmpDir() string {
	theStore.mu.Lock()
	defer theStore.mu.Unlock()
	return theStore.dir
}

func partPath() string { return filepath.Join(tmpDir(), partName) }

// begin：新任务开始（清上一任务状态，允许打开临时文件；上一任务的句柄先关）。
func (s *cacheStore) begin(dir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		_ = s.file.Close() // Rust 靠 Drop 关，Go 必须显式关（Windows 句柄不关删不掉文件夹）
	}
	s.dir, s.file, s.total, s.covered, s.coveredBytes, s.sealed = dir, nil, 0, nil, 0, false
}

// seal：任务结束（关句柄、清状态、封存——迟到的探路通道不能再建文件夹）。
func (s *cacheStore) seal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		_ = s.file.Close()
	}
	s.file, s.total, s.covered, s.coveredBytes, s.sealed = nil, 0, nil, 0, true
}

// open：建临时文件夹 + 预分配等长临时文件；重复调用（同一总长）无事发生。
func (s *cacheStore) open(total uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return errors.New("任务已结束，不再打开临时文件")
	}
	if s.file != nil {
		if s.total == total {
			return nil
		}
		return fmt.Errorf("临时文件已按 %dB 打开，不能再按 %dB 重开", s.total, total)
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return fmt.Errorf("建临时文件夹失败: %w", err)
	}
	f, err := os.Create(filepath.Join(s.dir, partName))
	if err != nil {
		return fmt.Errorf("建临时文件失败: %w", err)
	}
	if err := f.Truncate(int64(total)); err != nil {
		f.Close()
		return fmt.Errorf("预分配临时文件失败: %w", err)
	}
	s.file, s.total = f, total
	return nil
}

// runEndOf：pos 起连续盖到的终点；pos 本身没盖住就返回 pos（覆盖表升序，二分）。
func runEndOf(covered []spanT, pos uint64) uint64 {
	i := sort.Search(len(covered), func(i int) bool { return covered[i].Start > pos })
	if i > 0 && covered[i-1].End > pos {
		return covered[i-1].End
	}
	return pos
}

// haveFrom：续传点——从 start 往后连续盖到了哪（钳在 end 内）。
func (s *cacheStore) haveFrom(start, end uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := runEndOf(s.covered, start)
	if e > end {
		e = end
	}
	return e - start
}

// coveredRunEnd：从 pos 起连续盖到的终点（切尾定边界用）。
func (s *cacheStore) coveredRunEnd(pos uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return runEndOf(s.covered, pos)
}

// writeAt：把一帧写进文件绝对位置，返回新盖住的字节数（重复写不计）。
// 边界防御：总长未定案 / 区间越界当场拒绝——错误区间进覆盖表会让"盖满"判定失真。
func (s *cacheStore) writeAt(pos uint64, data []byte) (uint64, error) {
	end := pos + uint64(len(data))
	if end < pos {
		return 0, errors.New("写入区间加法溢出")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.total == 0 {
		return 0, errors.New("总长未定案, 拒绝写盘")
	}
	if pos > s.total || end > s.total {
		return 0, fmt.Errorf("写入越界: [%d, %d) 超出总长 %d", pos, end, s.total)
	}
	if s.file == nil {
		return 0, errors.New("临时文件未打开")
	}
	off := 0
	for off < len(data) {
		n, err := s.file.WriteAt(data[off:], int64(pos)+int64(off))
		if err != nil {
			return 0, err
		}
		if n == 0 {
			return 0, io.ErrShortWrite
		}
		off += n
	}
	newly := insertCovered(&s.covered, pos, end)
	s.coveredBytes += newly
	return newly, nil
}

// insertCovered：插入一段并吸收左右相接/重叠的段，返回新盖住的字节数。
func insertCovered(covered *[]spanT, lo, hi uint64) uint64 {
	s := *covered
	old := uint64(0)
	// 左邻：起点 <= lo 的最后一段，相接或重叠才吸收。
	i := sort.Search(len(s), func(i int) bool { return s[i].Start > lo })
	if i > 0 && s[i-1].End >= lo {
		j := i - 1
		old += s[j].End - s[j].Start
		lo = s[j].Start
		if s[j].End > hi {
			hi = s[j].End
		}
		s = append(s[:j], s[j+1:]...)
		i = j
	}
	// 右侧：起点落在 (lo, hi] 的段逐个吸收。
	for i < len(s) && s[i].Start <= hi {
		old += s[i].End - s[i].Start
		if s[i].End > hi {
			hi = s[i].End
		}
		s = append(s[:i], s[i+1:]...)
	}
	s = append(s, spanT{})
	copy(s[i+1:], s[i:])
	s[i] = spanT{lo, hi}
	*covered = s
	newly := hi - lo - old
	return newly
}

// isComplete：是否已盖满整个文件。
func (s *cacheStore) isComplete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total > 0 && s.coveredBytes >= s.total
}

// gaps：覆盖表里没盖住的区间（升序）。
func (s *cacheStore) gaps() []spanT {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []spanT
	expect := uint64(0)
	for _, c := range s.covered {
		if c.Start > expect {
			out = append(out, spanT{expect, c.Start})
		}
		if c.End > expect {
			expect = c.End
		}
	}
	if expect < s.total {
		out = append(out, spanT{expect, s.total})
	}
	return out
}

// publish：把下好的临时文件放到目标位置：同卷直接改名；跨卷先拷到目标目录的临时名再改名，
// 拷贝中途失败删临时文件，绝不把半个最终文件留在目标位置。
func publish(src, target string) error {
	if parent := filepath.Dir(target); parent != "" {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return fmt.Errorf("建目标目录失败: %w", err)
		}
	}
	if err := os.Rename(src, target); err == nil {
		return nil
	}
	staged := target + ".staging"
	_ = os.Remove(staged)
	if err := copyFile(src, staged); err != nil {
		_ = os.Remove(staged)
		return fmt.Errorf("跨卷拷贝失败: %w", err)
	}
	if err := os.Rename(staged, target); err != nil {
		_ = os.Remove(staged)
		return fmt.Errorf("跨卷发布改名失败: %w", err)
	}
	if err := os.Remove(src); err != nil {
		return fmt.Errorf("删临时文件失败: %w", err)
	}
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// finish：收尾——必须已盖满且覆盖表形状恰为一段 [0,total)；刷盘关句柄后发布到目标位置。返回总长。
func (s *cacheStore) finish(target string) (uint64, error) {
	s.mu.Lock()
	if s.total == 0 || s.coveredBytes < s.total {
		b := s.coveredBytes
		s.mu.Unlock()
		return 0, fmt.Errorf("分片未收齐: %d/%dB", b, s.total)
	}
	contiguous := len(s.covered) == 1 && s.covered[0].Start == 0 && s.covered[0].End == s.total
	if !contiguous {
		n := len(s.covered)
		s.mu.Unlock()
		return 0, fmt.Errorf("覆盖表形状异常(%d 段), 拒绝发布", n)
	}
	if s.file != nil {
		if err := s.file.Sync(); err != nil {
			s.mu.Unlock()
			return 0, fmt.Errorf("刷盘失败: %w", err)
		}
		_ = s.file.Close() // 发布（改名）前必须关句柄（Windows 语义，对齐 Rust Drop）
	}
	total := s.total
	s.file = nil
	s.mu.Unlock()
	if err := publish(partPath(), target); err != nil {
		return 0, err
	}
	return total, nil
}
