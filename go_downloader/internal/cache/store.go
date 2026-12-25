// 分片落盘账本：探到总长后预分配等长临时文件，每帧按文件绝对位置直接写（幂等，重复下同一段无副作用）；
// 覆盖表记录已落盘区间（升序、互不相接），完成与否只看是否盖满。对齐 src/server/mitm/download/cache.rs。
package cache

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const partName = "download.part"

type Store struct {
	mu           sync.Mutex
	dir          string
	file         *os.File
	total        uint64
	covered      []Span // 升序、互不相接、互不重叠
	coveredBytes uint64
	sealed       bool
}

// TheStore：单任务进程一份全局账本。
var TheStore Store

func TmpDir() string {
	TheStore.mu.Lock()
	defer TheStore.mu.Unlock()
	return TheStore.dir
}

func PartPath() string { return filepath.Join(TmpDir(), partName) }

// begin：新任务开始（清上一任务状态，允许打开临时文件；上一任务的句柄先关）。
func (s *Store) Begin(dir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		_ = s.file.Close() // Rust 靠 Drop 关，Go 必须显式关（Windows 句柄不关删不掉文件夹）
	}
	s.dir, s.file, s.total, s.covered, s.coveredBytes, s.sealed = dir, nil, 0, nil, 0, false
}

// seal：任务结束（关句柄、清状态、封存——迟到的探路通道不能再建文件夹）。
func (s *Store) Seal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		_ = s.file.Close()
	}
	s.file, s.total, s.covered, s.coveredBytes, s.sealed = nil, 0, nil, 0, true
}

// open：建临时文件夹 + 预分配等长临时文件；重复调用（同一总长）无事发生。
func (s *Store) Open(total uint64) error {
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

// writeAt：把一帧写进文件绝对位置，返回新盖住的字节数（重复写不计）。
// 边界防御：总长未定案 / 区间越界当场拒绝——错误区间进覆盖表会让"盖满"判定失真。
func (s *Store) WriteAt(pos uint64, data []byte) (uint64, error) {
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

// Publish：把下好的临时文件放到目标位置：同卷直接改名；跨卷先拷到目标目录的临时名再改名，
// 拷贝中途失败删临时文件，绝不把半个最终文件留在目标位置。
func Publish(src, target string) error {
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
func (s *Store) Finish(target string) (uint64, error) {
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
	if err := Publish(PartPath(), target); err != nil {
		return 0, err
	}
	return total, nil
}

// FileExists：目标是否已存在。
func FileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
