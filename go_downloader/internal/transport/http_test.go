// 协议解析单测：Content-Range/总长/文件名。
package transport

import (
	"net/http"
	"testing"
)

// ParseContentRange：bytes a-b/total；`*` 总长；非 bytes 单元拒绝。
func TestParseContentRange(t *testing.T) {
	s, e, total, ok := ParseContentRange("bytes 100-199/1000")
	if !ok || s != 100 || e != 199 || total == nil || *total != 1000 {
		t.Fatalf("解析错: %d %d %v %v", s, e, total, ok)
	}
	s, e, total, ok = ParseContentRange("bytes 0-0/*")
	if !ok || s != 0 || e != 0 || total != nil {
		t.Fatalf("总长 * 应为 nil: %v", total)
	}
	if _, _, _, ok := ParseContentRange("items 1-2/10"); ok {
		t.Fatal("非 bytes 单元应拒绝")
	}
}

// TotalOf：206 看 Content-Range，200 看 Content-Length。
func TestTotalOf(t *testing.T) {
	resp := &http.Response{Header: http.Header{}}
	resp.Header.Set("Content-Range", "bytes 0-99/12345")
	if got := TotalOf(resp); got != 12345 {
		t.Fatalf("Content-Range 总长: %d", got)
	}
	resp2 := &http.Response{Header: http.Header{}}
	resp2.Header.Set("Content-Length", "777")
	if got := TotalOf(resp2); got != 777 {
		t.Fatalf("Content-Length 总长: %d", got)
	}
}

// DispositionName：服务器名优先、去路径、RFC5987 解码（mime 包行为）。
func TestDispositionName(t *testing.T) {
	h := http.Header{}
	h.Set("Content-Disposition", `attachment; filename="setup.exe"`)
	if got := DispositionName(h); got != "setup.exe" {
		t.Fatalf("filename: %q", got)
	}
	h2 := http.Header{}
	h2.Set("Content-Disposition", `attachment; filename*=UTF-8''%E5%A5%BD%E5%8E%8B%E7%BC%A9.zip`)
	if got := DispositionName(h2); got != "好压缩.zip" {
		t.Fatalf("filename* 应解码: %q", got)
	}
	h3 := http.Header{}
	h3.Set("Content-Disposition", `attachment; filename="a/b/evil.exe"`)
	if got := DispositionName(h3); got != "evil.exe" {
		t.Fatalf("应只留最后一段: %q", got)
	}
}

// FileNameOf：剥查询串、只留最后一段、空名兜底。
func TestFileNameOf(t *testing.T) {
	cases := map[string]string{
		"https://x.com/a/b/file.zip?token=1": "file.zip",
		"https://x.com/":                     "download.bin",
		"bare.bin":                           "bare.bin",
	}
	for in, want := range cases {
		if got := FileNameOf(in); got != want {
			t.Fatalf("FileNameOf(%q) = %q, want %q", in, got, want)
		}
	}
}
