// 覆盖表：已落盘区间（升序、互不相接）与连续段/缺口判定。
package cache

import "sort"

type Span struct {
	Start uint64
	End   uint64
}

// runEndOf：pos 起连续盖到的终点；pos 本身没盖住就返回 pos（覆盖表升序，二分）。
func runEndOf(covered []Span, pos uint64) uint64 {
	i := sort.Search(len(covered), func(i int) bool { return covered[i].Start > pos })
	if i > 0 && covered[i-1].End > pos {
		return covered[i-1].End
	}
	return pos
}

// haveFrom：续传点——从 start 往后连续盖到了哪（钳在 end 内）。
func (s *Store) HaveFrom(start, end uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := runEndOf(s.covered, start)
	if e > end {
		e = end
	}
	return e - start
}

// coveredRunEnd：从 pos 起连续盖到的终点（切尾定边界用）。
func (s *Store) CoveredRunEnd(pos uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return runEndOf(s.covered, pos)
}

// writeAt：把一帧写进文件绝对位置，返回新盖住的字节数（重复写不计）。

// insertCovered：插入一段并吸收左右相接/重叠的段，返回新盖住的字节数。
func insertCovered(covered *[]Span, lo, hi uint64) uint64 {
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
	s = append(s, Span{})
	copy(s[i+1:], s[i:])
	s[i] = Span{lo, hi}
	*covered = s
	newly := hi - lo - old
	return newly
}

// isComplete：是否已盖满整个文件。

// isComplete：是否已盖满整个文件。
func (s *Store) IsComplete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total > 0 && s.coveredBytes >= s.total
}

// gaps：覆盖表里没盖住的区间（升序）。
func (s *Store) Gaps() []Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Span
	expect := uint64(0)
	for _, c := range s.covered {
		if c.Start > expect {
			out = append(out, Span{expect, c.Start})
		}
		if c.End > expect {
			expect = c.End
		}
	}
	if expect < s.total {
		out = append(out, Span{expect, s.total})
	}
	return out
}

// Publish：把下好的临时文件放到目标位置：同卷直接改名；跨卷先拷到目标目录的临时名再改名，
