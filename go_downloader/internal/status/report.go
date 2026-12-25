// 进度上报：总落盘字节与给主程序内存态的一行总进度快照（不落盘）。
package status

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"
)

// DoneBytes：总落盘字节（含首片）——恒等于账本 done，采样任务读它算速度与进度。
var DoneBytes atomic.Uint64

// StatusSnap：给主程序 WebUI 的一行总进度快照。
type StatusSnap struct {
	Done     uint64 `json:"done"`
	Total    uint64 `json:"total"`
	SpeedBps uint64 `json:"speed"`
	Stage    string `json:"stage"`
	Error    string `json:"error,omitempty"`
	Finished bool   `json:"finished"`
	Handoff  bool   `json:"handoff"`
}

var statusHTTP = &http.Client{Timeout: 1 * time.Second}

// PostStatus：把总进度快照推给主程序内存态（不落盘）；主程序没开或推送失败静默忽略，不影响下载。
func PostStatus(endpoint string, st StatusSnap) {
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
