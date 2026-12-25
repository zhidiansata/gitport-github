// 探路辅助与请求小工具：Range 请求构造、Content-Range/总长解析、文件名、跳转解析、起点校验。
// 对齐 src/server/mitm/download/probe.rs 与 channel.rs 的响应头判定。
package transport

import (
	"compress/gzip"
	"compress/zlib"
	"io"

	"context"
	"errors"
	"fmt"
	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
	"mime"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
)

// HasContentEncoding：响应是否带实际压缩编码（identity 视为未压缩）。
func HasContentEncoding(resp *http.Response) bool {
	enc := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	return enc != "" && enc != "identity"
}

// DecodeBody：按 Content-Encoding 包解码器——只用于 200 整包流式响应（镜像会无视
// Accept-Encoding: identity 强推 gzip；整包解码后即完整原文）。
// 206 区间响应带压缩时 Range 落在压缩字节上，各片解码后拼不回原文，已在 downloadSpan 拒收。
func DecodeBody(resp *http.Response) (io.ReadCloser, error) {
	switch strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding"))) {
	case "", "identity":
		return resp.Body, nil
	case "gzip":
		return gzip.NewReader(resp.Body)
	case "deflate":
		// 生态里 "deflate" 多为 zlib 包装；裸 flate 罕见，首读失败不兜底（fail-fast）。
		return zlib.NewReader(resp.Body)
	case "br":
		// brotli.Reader 无 Close，借 NopCloser 成形；底层 resp.Body 由调用方 defer 关。
		return io.NopCloser(brotli.NewReader(resp.Body)), nil
	case "zstd":
		zr, err := zstd.NewReader(resp.Body)
		if err != nil {
			return nil, err
		}
		return zr.IOReadCloser(), nil
	default:
		return nil, fmt.Errorf("不认识的 Content-Encoding: %q", resp.Header.Get("Content-Encoding"))
	}
}

// ProbeLen：探路片大小（512KB），全来源第 0 通道并行探路，胜者把它跑完落文件头。
const ProbeLen uint64 = 512 << 10

// HostOf：从 URL 取 host（authority 原样含端口；裸串按 `/` 切首段兜底）。
func HostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		if i := strings.Index(rawURL, "/"); i >= 0 {
			return rawURL[:i]
		}
		return rawURL
	}
	return u.Host
}

// FileNameOf：URL 末段取文件名（剥查询串、只留最后一段、空名兜底——与 Rust rsplit 语义一致，
// 尾斜杠后的空段 = 空名兜底，不吞掉上一段）。
func FileNameOf(rawURL string) string {
	s := strings.SplitN(rawURL, "?", 2)[0]
	seg := s
	if i := strings.LastIndexAny(s, "/\\"); i >= 0 {
		seg = s[i+1:]
	}
	if seg == "" {
		return "download.bin"
	}
	return seg
}

// ResolveLocation：相对 Location 解析成绝对 URL（url 包处理绝对/相对/../query 全形态），解析失败原样交回。
func ResolveLocation(base, loc string) string {
	b, err := url.Parse(base)
	if err != nil {
		return loc
	}
	r, err := b.Parse(loc)
	if err != nil {
		return loc
	}
	return r.String()
}

// NewRangeReq：Range GET（浏览器 UA；区间 [first,last] 闭区间）。
// Accept-Encoding 必须显式 identity：x/net/http2 客户端会自动加 gzip 而不解压（镜像真会压），
// Rust h1 版从不发该头，行为对齐靠这一行钉住。
func NewRangeReq(ctx context.Context, rawURL string, first, last uint64) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", BrowserUA)
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", first, last))
	return req, nil
}

// ParseContentRange：`bytes a-b/total` → (起点, 末偏移, 总长指针)；总长 `*` 记 nil。
func ParseContentRange(s string) (uint64, uint64, *uint64, bool) {
	unit, rest, ok := strings.Cut(s, " ")
	if !ok || !strings.EqualFold(unit, "bytes") {
		return 0, 0, nil, false
	}
	rangePart, totalPart, ok := strings.Cut(rest, "/")
	if !ok {
		return 0, 0, nil, false
	}
	var total *uint64
	t := strings.TrimSpace(totalPart)
	if t == "*" {
		total = nil
	} else {
		v, err := strconv.ParseUint(t, 10, 64)
		if err != nil {
			return 0, 0, nil, false
		}
		total = &v
	}
	a, b, ok := strings.Cut(strings.TrimSpace(rangePart), "-")
	if !ok {
		return 0, 0, nil, false
	}
	start, err1 := strconv.ParseUint(strings.TrimSpace(a), 10, 64)
	end, err2 := strconv.ParseUint(strings.TrimSpace(b), 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, nil, false
	}
	return start, end, total, true
}

// TotalOf：响应头读总长：206 看 Content-Range 的 /总长，200 看 Content-Length；都没有 = 0。
func TotalOf(resp *http.Response) uint64 {
	if cr := resp.Header.Get("Content-Range"); cr != "" {
		if _, _, total, ok := ParseContentRange(cr); ok && total != nil {
			return *total
		}
	}
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		if v, err := strconv.ParseUint(strings.TrimSpace(cl), 10, 64); err == nil {
			return v
		}
	}
	return 0
}

// Usable：非 2xx 或 text/html 挑战页不算数（公共镜像常见）。
func Usable(resp *http.Response) bool {
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false
	}
	return !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/html")
}

// DispositionName：Content-Disposition 的 filename 取名（mime 包自动处理 RFC 5987 filename* 与续行）；
// 只留最后一段，防镜像塞路径。
func DispositionName(h http.Header) string {
	cd := h.Get("Content-Disposition")
	if cd == "" {
		return ""
	}
	_, params, err := mime.ParseMediaType(cd)
	if err != nil {
		return ""
	}
	name := filepath.Base(params["filename"])
	if name == "." || name == ".." || name == "/" || name == `\` {
		return ""
	}
	return name
}

// CheckRangeStart：206 的 Content-Range 起点必须等于请求起点；总长已定案时还须与定案一致
// （镜像缓存旧版本文件在此拦下）。缺失/畸形一律报错。
func CheckRangeStart(resp *http.Response, want uint64, settled *uint64) error {
	cr := resp.Header.Get("Content-Range")
	if cr == "" {
		return fmt.Errorf("Content-Range 起点不符(缺失): 要 %d", want)
	}
	start, _, total, ok := ParseContentRange(cr)
	if !ok || start != want {
		return fmt.Errorf("Content-Range 起点不符(实得 %q): 要 %d", cr, want)
	}
	if settled != nil {
		if total == nil {
			return fmt.Errorf("Content-Range 总长缺失(*), 已定案 %d: 无法验证版本一致性, 拒绝", *settled)
		}
		if *total != *settled {
			return fmt.Errorf("Content-Range 总长不符: 本镜像 %d != 定案 %d (疑似旧版本文件)", *total, *settled)
		}
	}
	return nil
}

// ErrRedirectWithoutLocation：跟跳腿缺 Location。
var ErrRedirectWithoutLocation = errors.New("跳转无 Location")
