// 状态汇总器：下载核心只管下载、把状态与事件写进来；UI（TUI/plain/json）只读快照。
// 对齐 Rust DownloadStatus/ChannelInfo 面板模型，外加事件环形缓冲（终端只留最近 N 条）。
package main

import (
	"sync"
	"time"
)

// Event：一条终端事件（Seq 全局单调，UI 按 Seq 增量拉新）。
type Event struct {
	Seq  int       `json:"seq"`
	At   time.Time `json:"at"`
	Tag  string    `json:"tag"`
	Text string    `json:"text"`
}

// ChanView：通道一行（明细区显示）。
type ChanView struct {
	ID       uint64 `json:"id"`
	State    string `json:"state"` // dial/idle/busy
	InFlight uint64 `json:"in_flight"`
	Done     uint64 `json:"done"`
	Span     spanT  `json:"span"`
}

// SourceView：来源一行（总览区显示）。
type SourceView struct {
	Key       string     `json:"key"`
	Label     string     `json:"label"`
	Reason    string     `json:"reason"`
	Done      uint64     `json:"done"`
	Want      uint64     `json:"want"`
	SpeedBps  uint64     `json:"speed"`
	Alive     bool       `json:"alive"`
	ChanCount int        `json:"chan_count"`
	Chans     []ChanView `json:"chans"`
}

// Snapshot：UI 一拍的完整快照。
type Snapshot struct {
	Stage    string       `json:"stage"`
	URL      string       `json:"url"`
	FileName string       `json:"file_name"`
	Total    uint64       `json:"total"`
	Done     uint64       `json:"done"`
	SpeedBps uint64       `json:"speed"`
	AvgBps   uint64       `json:"avg"`
	Elapsed  time.Duration `json:"-"`
	Sources  []SourceView `json:"sources"`
	Events   []Event      `json:"events"`
	Finished bool         `json:"finished"`
	Err      string       `json:"error,omitempty"`
}

// Agg：汇总器（互斥锁一把，核心多 goroutine 写、UI 单读者）。
type Agg struct {
	mu        sync.Mutex
	stage     string
	url       string
	fileName  string
	total     uint64
	done      uint64
	speedBps  uint64
	avgBps    uint64
	elapsed   time.Duration
	sources   map[string]*SourceView
	order     []string
	events    []Event
	nextSeq   int
	finished  bool
	err       string
	fileLog   func(text string) // --log 全量事件落文件（可为 nil）
}

const eventRingCap = 300

func NewAgg() *Agg {
	return &Agg{
		stage:   "启动",
		sources: map[string]*SourceView{},
	}
}

// SetFileLog：挂全量事件落文件。
func (a *Agg) SetFileLog(f func(text string)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fileLog = f
}

// Event：记一条事件（标签风格沿用 Rust：[建连]/[探路]/[派发]/[加速器]/[对账]/[警报]/[收尾]）。
func (a *Agg) Event(tag, text string) {
	a.mu.Lock()
	a.nextSeq++
	ev := Event{Seq: a.nextSeq, At: time.Now(), Tag: tag, Text: text}
	a.events = append(a.events, ev)
	if len(a.events) > eventRingCap {
		a.events = a.events[len(a.events)-eventRingCap:]
	}
	fl := a.fileLog
	a.mu.Unlock()
	if fl != nil {
		fl(ev.At.Format("15:04:05 ") + "[" + tag + "] " + text)
	}
}

// EventsSince：Seq 之后的全部事件（plain 模式增量打印）。
func (a *Agg) EventsSince(seq int) []Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []Event
	for _, e := range a.events {
		if e.Seq > seq {
			out = append(out, e)
		}
	}
	return out
}

// LastSeq：当前事件序号。
func (a *Agg) LastSeq() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.nextSeq
}

// UpsertSource：来源登记/更新（按 key 找到则覆盖，否则追加；order 保持首现顺序）。
func (a *Agg) UpsertSource(key, label, reason string, done, want, speedBps uint64, chans []ChanView) {
	a.mu.Lock()
	defer a.mu.Unlock()
	sv, ok := a.sources[key]
	if !ok {
		sv = &SourceView{Key: key}
		a.sources[key] = sv
		a.order = append(a.order, key)
	}
	sv.Label, sv.Reason, sv.Done, sv.Want, sv.SpeedBps, sv.Chans = label, reason, done, want, speedBps, chans
	sv.Alive = reason == ""
	sv.ChanCount = len(chans)
}

// RemoveSource：来源退场，从面板彻底删掉。
func (a *Agg) RemoveSource(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sources, key)
	for i, k := range a.order {
		if k == key {
			a.order = append(a.order[:i], a.order[i+1:]...)
			break
		}
	}
}

// Progress：总进度（100ms 采样任务持续喂）。
func (a *Agg) Progress(done, total, speedBps, avgBps uint64, elapsed time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.done, a.total, a.speedBps, a.avgBps, a.elapsed = done, total, speedBps, avgBps, elapsed
}

// Stage：阶段文字。
func (a *Agg) Stage(s string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stage = s
}

// SetMeta：任务元信息（URL/文件名）。
func (a *Agg) SetMeta(url, fileName string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.url, a.fileName = url, fileName
}

// Finish：任务定局（成功 err 为空）。
func (a *Agg) Finish(err string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.finished, a.err = true, err
	if err == "" {
		a.stage = "完成"
	} else {
		a.stage = "失败"
	}
}

// Cancelled：取消定局（finished 置位，界面据此收场）。
func (a *Agg) Cancelled() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.finished, a.err, a.stage = true, "", "已取消"
}

// Snapshot：现打一帧。
func (a *Agg) Snapshot() Snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := Snapshot{
		Stage:    a.stage,
		URL:      a.url,
		FileName: a.fileName,
		Total:    a.total,
		Done:     a.done,
		SpeedBps: a.speedBps,
		AvgBps:   a.avgBps,
		Elapsed:  a.elapsed,
		Finished: a.finished,
		Err:      a.err,
	}
	for _, k := range a.order {
		if sv, ok := a.sources[k]; ok {
			cp := *sv
			cp.Chans = append([]ChanView(nil), sv.Chans...)
			s.Sources = append(s.Sources, cp)
		}
	}
	s.Events = append([]Event(nil), a.events...)
	return s
}
