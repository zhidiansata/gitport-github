// 探路辅助与请求小工具：Range 请求构造、Content-Range/总长解析、文件名、跳转解析、起点校验。
// 对齐 src/server/mitm/download/probe.rs 与 channel.rs 的响应头判定。
package main

import (
	"context"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
)

// probeLen：探路片大小（512KB），全来源第 0 通道并行探路，胜者把它跑完落文件头。
const probeLen uint64 = 512 << 10

// hostOf：从 URL 取 host（authority 原样含端口；裸串按 `/` 切首段兜底）。
func hostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		if i := strings.Index(rawURL, "/"); i >= 0 {
			return rawURL[:i]
		}
		return rawURL
	}
	return u.Host
}

// fileNameOf：URL 末段取文件名（剥查询串、只留最后一段、空名兜底——与 Rust rsplit 语义一致，
// 尾斜杠后的空段 = 空名兜底，不吞掉上一段）。
func fileNameOf(rawURL string) string {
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

// hasToken：查询串带 token/sig/expires = 私有链接，只走直连。
func hasToken(rawURL string) bool {
	_, query, found := strings.Cut(rawURL, "?")
	if !found {
		return false
	}
	for _, pair := range strings.Split(query, "&") {
		key := strings.SplitN(pair, "=", 2)[0]
		key = strings.ToLower(key)
		if strings.Contains(key, "token") || strings.Contains(key, "sig") || strings.Contains(key, "expires") {
			return true
		}
	}
	return false
}

// resolveLocation：相对 Location 解析成绝对 URL（url 包处理绝对/相对/../query 全形态），解析失败原样交回。
func resolveLocation(base, loc string) string {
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

// newRangeReq：Range GET（浏览器 UA；区间 [first,last] 闭区间）。
// Accept-Encoding 必须显式 identity：x/net/http2 客户端会自动加 gzip 而不解压（镜像真会压），
// Rust h1 版从不发该头，行为对齐靠这一行钉住。
func newRangeReq(ctx context.Context, rawURL string, first, last uint64) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", first, last))
	return req, nil
}

// parseContentRange：`bytes a-b/total` → (起点, 末偏移, 总长指针)；总长 `*` 记 nil。
func parseContentRange(s string) (uint64, uint64, *uint64, bool) {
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

// totalOf：响应头读总长：206 看 Content-Range 的 /总长，200 看 Content-Length；都没有 = 0。
func totalOf(resp *http.Response) uint64 {
	if cr := resp.Header.Get("Content-Range"); cr != "" {
		if _, _, total, ok := parseContentRange(cr); ok && total != nil {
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

// usable：非 2xx 或 text/html 挑战页不算数（公共镜像常见）。
func usable(resp *http.Response) bool {
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false
	}
	return !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/html")
}

// dispositionName：Content-Disposition 的 filename 取名（mime 包自动处理 RFC 5987 filename* 与续行）；
// 只留最后一段，防镜像塞路径。
func dispositionName(h http.Header) string {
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

// checkRangeStart：206 的 Content-Range 起点必须等于请求起点；总长已定案时还须与定案一致
// （镜像缓存旧版本文件在此拦下）。缺失/畸形一律报错。
func checkRangeStart(resp *http.Response, want uint64, settled *uint64) error {
	cr := resp.Header.Get("Content-Range")
	if cr == "" {
		return fmt.Errorf("Content-Range 起点不符(缺失): 要 %d", want)
	}
	start, _, total, ok := parseContentRange(cr)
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

// errRedirectWithoutLocation：跟跳腿缺 Location。
var errRedirectWithoutLocation = errors.New("跳转无 Location")
