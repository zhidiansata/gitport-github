// 派发器/加速器：待派队列按 ECT 竞标派片、切尾重派、区间直交回队。
// 对齐 src/server/mitm/download/mod.rs 的纯逻辑与调度常量。
package engine

import (
	"go_downloader/internal/cache"
	"time"
)

// 调度常量（对齐 mod.rs）。
const (
	headBudgetConst     = 8 * time.Second         // 单请求响应头预算
	defaultMaxStreams   = 32                      // settings 未给 accelThreads 时的在途流上限兜底
	maxStreamsPerSource = 12                      // 单来源常驻 h2 上的流上限
	cool                = 3 * time.Second         // 静默/拨号失败冷却期
	accelTrigger        = 3 * time.Second         // 加速器起跑触发
	accelInterval       = 1000 * time.Millisecond // 加速器周期
	minStreamAge        = 2000 * time.Millisecond // 新流允许被切尾的最小存活期
	minKeepBytes        = 64 << 10                // 切尾最小留量，杜绝 1 字节空转
	cutOverMS           = 2000.0                  // 切尾门槛：剩余工作量 >2s
	keepMS              = 900.0                   // 切尾保留 0.9s
	cutMinMS            = 1100.0                  // 切出量下限 1.1s
	askTimeout          = 200 * time.Millisecond  // 机器人回执超时
	noProgressTo        = 60 * time.Second        // 落盘零进展判失败
	mainTick            = 200 * time.Millisecond
)

// DispatchState：主流程调度态（待派队列/切片就绪）。
type DispatchState struct {
	pending    []cache.Span // 队首 = 下标 0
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

