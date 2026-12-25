// 派发器/加速器/对账：待派队列按 ECT 竞标派片、切尾重派、没人管的区间切回队列。
// 对齐 src/server/mitm/download/mod.rs 的纯逻辑与调度常量。
package engine

import (
	"go_downloader/internal/cache"
	"sort"
	"time"
)

// 调度常量（对齐 mod.rs）。
const (
	headBudgetConst = 8 * time.Second         // 单请求响应头预算
	maxK            = 32                      // 全任务并发通道硬上限
	cool            = 3 * time.Second         // 静默/拨号失败冷却期
	sweepPiece      = 2 << 20                 // 对账切片上限 2MB
	accelTrigger    = 3 * time.Second         // 加速器起跑触发
	accelInterval   = 2500 * time.Millisecond // 加速器周期
	cutOverMS       = 2000.0                  // 切尾门槛：剩余工作量 >2s
	keepMS          = 900.0                   // 切尾保留 0.9s
	cutMinMS        = 1100.0                  // 切出量下限 1.1s
	sweepEvery      = 1 * time.Second         // 兜底对账间隔
	askTimeout      = 200 * time.Millisecond  // 机器人回执超时
	noProgressTo    = 60 * time.Second        // 落盘零进展判失败
	mainTick        = 200 * time.Millisecond
)

// DispatchState：主流程调度态（待派队列/派发途中/切片就绪）。
type DispatchState struct {
	pending    []cache.Span // 队首 = 下标 0
	inTransit  []cache.Span
	spansReady bool
}

// cutSpans：均分切块——[start,end) 切 n 片等大（末片吸收尾差）、首尾相接。
func cutSpans(start, end, n uint64) []cache.Span {
	length := end - start
	if length == 0 {
		return nil
	}
	if n == 0 {
		n = 1
	}
	piece := (length + n - 1) / n
	var out []cache.Span
	for s := start; s < end; {
		e := s + piece
		if e > end {
			e = end
		}
		if e > s {
			out = append(out, cache.Span{Start: s, End: e})
		}
		s = e
	}
	return out
}

// planSpansWithHead：均分但首片必须盖住探路已落盘的 [0,head)。
func planSpansWithHead(total uint64, channels int, head uint64) []cache.Span {
	if head > total {
		head = total
	}
	if head == total {
		if total == 0 {
			return nil
		}
		return []cache.Span{{Start: 0, End: total}}
	}
	out := cutSpans(head, total, uint64(channels))
	out[0].Start = 0
	return out
}

// splitSpan：一段均分成每片不超过 max 的若干片。
func splitSpan(sp cache.Span, max uint64) []cache.Span {
	length := sp.End - sp.Start
	if max == 0 {
		max = 1
	}
	return cutSpans(sp.Start, sp.End, (length+max-1)/max)
}

// splitSpansEven：切下尾段按最均匀拆分公式拆成尽量接近 nMax 片的连续子片
// （q=总数/n 整除，每片 q 或 q+1；片不跨原区间；总尾段不足时保持实际可行份数）。
func splitSpansEven(tails []cache.Span, nMax int) []cache.Span {
	total := uint64(0)
	for _, t := range tails {
		total += t.End - t.Start
	}
	if total == 0 || nMax == 0 {
		return nil
	}
	n := nMax
	if uint64(n) > total {
		n = int(total)
	}
	if n < 1 {
		n = 1
	}
	q := int64(total / uint64(n))
	// 每个原区间份数：L = ⌈a/(q+1)⌉ 起步（非空区间至少 1 片）。
	t := make([]int, len(tails))
	sum := 0
	for i, sp := range tails {
		a := int64(sp.End - sp.Start)
		t[i] = int((a + q) / (q + 1))
		if t[i] < 1 {
			t[i] = 1
		}
		sum += t[i]
	}
	if sum < n {
		// 剩余份数按区间长度降序补，补到各自 U=⌊a/q⌋ 为止。
		order := make([]int, len(tails))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(x, y int) bool {
			return tails[order[x]].End-tails[order[x]].Start > tails[order[y]].End-tails[order[y]].Start
		})
		rem := n - sum
		for _, i := range order {
			if rem == 0 {
				break
			}
			a := int64(tails[i].End - tails[i].Start)
			u := a
			if q > 0 {
				u = a / q
			}
			add := u - int64(t[i])
			if add < 0 {
				add = 0
			}
			if add > int64(rem) {
				add = int64(rem)
			}
			t[i] += int(add)
			rem -= int(add)
		}
	}
	// sum > n（碎片尾巴多）：保持实际份数——每片仍 ≤q+1 均匀，不为凑上限切碎区间。
	var out []cache.Span
	for i, sp := range tails {
		out = append(out, cutSpans(sp.Start, sp.End, uint64(t[i]))...)
	}
	return out
}

// unowned：从缺口区间里扣掉"有人管"的区间，剩下没人管的（升序、互不相接）。
func unowned(gaps, owned []cache.Span) []cache.Span {
	sort.Slice(owned, func(i, j int) bool {
		if owned[i].Start != owned[j].Start {
			return owned[i].Start < owned[j].Start
		}
		return owned[i].End < owned[j].End
	})
	var out []cache.Span
	for _, g := range gaps {
		cur := g.Start
		for _, o := range owned {
			if o.End <= cur || o.Start >= g.End {
				continue // 不相交
			}
			if o.Start > cur {
				e := g.End
				if o.Start < e {
					e = o.Start
				}
				out = append(out, cache.Span{Start: cur, End: e})
			}
			if o.End > cur {
				cur = o.End
			}
			if cur >= g.End {
				break
			}
		}
		if cur < g.End {
			out = append(out, cache.Span{Start: cur, End: g.End})
		}
	}
	return out
}
