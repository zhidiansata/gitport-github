// content 名单匹配：CLI 只剩一个路由知识——host 是不是 content 域（决定 TLS 带不带 SNI）。
// 候选 IP/拓扑/竞速全部归主程序（DLT1 隧道的上游拨号在它那侧）。
// 名单来自 routes.json 的 "content" 数组；文件缺失 = 空名单 = 全按镜像处理（SNI=host，
// 与主程序自身"无路由表退系统 DNS"的降级同步）。
package main

import (
	"encoding/json"
	"os"
	"strings"
)

// rule：一条 content 规则（裸键 / `*.` 通配 + 括号排除）。
type rule struct {
	key      string
	bare     string
	subOnly  bool
	excludes []string
}

// splitRule：把 `domain(ex,other)` 拆成 (裸键, 排除项)。无括号 = 排除为空；裸键保留 `*.` 前缀。
func splitRule(raw string) (string, []string) {
	raw = strings.TrimSuffix(strings.TrimSpace(raw), ".")
	key := raw
	var excludes []string
	if i := strings.Index(raw, "("); i >= 0 {
		key = raw[:i]
		inside := strings.TrimSuffix(raw[i+1:], ")")
		for _, e := range strings.Split(inside, ",") {
			e = strings.ToLower(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(e), ".")))
			if e != "" {
				excludes = append(excludes, e)
			}
		}
	}
	return strings.ToLower(strings.TrimSpace(key)), excludes
}

// newRule：构造规则；裸键合法性 fail-fast（缺域名 / 乱字符 / 不像域名），坏键返回 nil 由调用方跳过。
func newRule(key string, excludes []string) *rule {
	lower := strings.ToLower(key)
	bare := lower
	subOnly := false
	if rest, ok := strings.CutPrefix(lower, "*."); ok {
		subOnly, bare = true, rest
	}
	if bare == "" || strings.Contains(bare, "*") {
		return nil
	}
	for _, b := range []byte(bare) {
		ok := (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '.' || b == '-' || b == '_'
		if !ok {
			return nil
		}
	}
	if !strings.Contains(bare, ".") || strings.HasPrefix(bare, ".") {
		return nil
	}
	return &rule{key: key, bare: bare, subOnly: subOnly, excludes: excludes}
}

// excludedBy：host 的紧邻裸键段是否命中排除列表。
func excludedBy(excludes []string, hostLower, bare string) bool {
	if len(excludes) == 0 {
		return false
	}
	prefix, ok := strings.CutSuffix(hostLower, "."+bare)
	if !ok || prefix == "" {
		return false
	}
	first := prefix
	if i := strings.LastIndex(prefix, "."); i >= 0 {
		first = prefix[i+1:]
	}
	if first == "" {
		return false
	}
	for _, e := range excludes {
		if rest, ok := strings.CutPrefix(e, "*"); ok { // 前导 *：后缀匹配（*-asset 命中 foo-asset）
			if rest != "" && strings.HasSuffix(first, rest) {
				return true
			}
		} else if rest, ok := strings.CutSuffix(e, "*"); ok { // 尾随 *：前缀匹配（copilot-* 命中 copilot-proxy）
			if rest != "" && strings.HasPrefix(first, rest) {
				return true
			}
		} else if first == e {
			return true
		}
	}
	return false
}

// hits：裸键只认自身，`*.` 认子域且要求点分隔边界；命中子域时再看括号排除。
func (r *rule) hits(hostLower string) bool {
	if r.subOnly {
		if len(hostLower) <= len(r.bare) || !strings.HasSuffix(hostLower, r.bare) ||
			hostLower[len(hostLower)-len(r.bare)-1] != '.' {
			return false
		}
		return !excludedBy(r.excludes, hostLower, r.bare)
	}
	return hostLower == r.bare
}

// contentList：content 名单（routes.json 只取 "content" 数组）。
type contentList struct {
	rules []*rule
}

type topoDoc struct {
	Routes struct {
		Content []string `json:"content"`
	} `json:"routes"`
}

// loadContentList：读 routes.json 的 routes.content 名单（content 名单嵌在 routes 对象里，
// 与 Rust parse_routes_tolerant 同位）；文件缺失/坏键跳过，坏 JSON = 空名单。
func loadContentList(path string) *contentList {
	cl := &contentList{}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cl
	}
	var doc topoDoc
	if json.Unmarshal(raw, &doc) != nil {
		return cl
	}
	for _, rawKey := range doc.Routes.Content {
		key, ex := splitRule(rawKey)
		if r := newRule(key, ex); r != nil {
			cl.rules = append(cl.rules, r)
		}
	}
	return cl
}

// isContent：host 是否 content 域。
func (cl *contentList) isContent(host string) bool {
	if cl == nil {
		return false
	}
	h := strings.ToLower(host)
	for _, r := range cl.rules {
		if r.hits(h) {
			return true
		}
	}
	return false
}
