// 通道连接：向主程序的下载通道服务（DLT1 行协议）要一条裸 TCP 隧道，再在隧道上跑 utls TLS(ALPN h2) + h2。
// 上游选 IP/竞速/防干扰拨号全部归主程序（它生产在跑的那套）；CLI 只负责 TLS——
// 透传看不见 ClientHello，无 SNI 配方（内容域）/SNI=host（镜像）留在这一侧。
// 协议必须 h2：GitHub 边缘节点对无 SNI 连接只伺候 h2（h1 请求被直接断连，实测；
// 主程序上游 require_alpn("h2") 同款），这也让跟跳换 host 变成同连接换流。
// 主程序不在 = 拨隧道失败 = 来源下架，无回退（CLI 是主程序的附属）。
package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"time"

	utls "github.com/refraction-networking/utls"
	"golang.org/x/net/http2"
)

const (
	tlsTimeout  = 1500 * time.Millisecond // TLS 握手限时（对齐 config.rs）
	lineTimeout = 5 * time.Second         // DLT1 回执行限时（主程序侧行读取同限）
)

// browserUA：恒定浏览器 UA（对齐 upstream.rs BROWSER_UA）。
const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

// utlsHandshake：Chrome 指纹握手（sni 传空 = 无 SNI；证书不校验；ALPN 只报 h2——边缘节点对无 SNI 只伺候 h2）。
func utlsHandshake(raw net.Conn, sni string) (net.Conn, error) {
	cfg := &utls.Config{
		ServerName:         sni,
		InsecureSkipVerify: true,
		NextProtos:         []string{"h2"},
	}
	c := utls.UClient(raw, cfg, utls.HelloChrome_120)
	_ = c.SetDeadline(time.Now().Add(tlsTimeout))
	if err := c.Handshake(); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("TLS 握手失败: %w", err)
	}
	_ = c.SetDeadline(time.Time{})
	return c, nil
}

// dialTunnel：向主程序通道服务要一条到 host:443 的裸 TCP 隧道（DLT1 行协议）。
// 返回的连接从行尾之后开始——它的第一段字节就是 CLI 的 ClientHello。
func dialTunnel(svcAddr, host string) (net.Conn, string, error) {
	c, err := net.DialTimeout("tcp", svcAddr, 2*time.Second)
	if err != nil {
		return nil, "", fmt.Errorf("主程序通道服务不可达(%s): %v", svcAddr, err)
	}
	_ = c.(*net.TCPConn).SetNoDelay(true)
	// 回执行限时：失败/超时都直接断开报错（无回退）。
	_ = c.SetDeadline(time.Now().Add(lineTimeout))
	if _, err := fmt.Fprintf(c, "DLT1 %s:443\n", host); err != nil {
		_ = c.Close()
		return nil, "", fmt.Errorf("隧道请求发送失败: %v", err)
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	// 注：服务端把 "OK ip\n" 单独一写、随后静等隧道字节，行后不可能有数据在途，
	// bufio 读过界在这里不成立（与 Rust 侧逐字节读等价安全）。
	if err != nil {
		_ = c.Close()
		return nil, "", fmt.Errorf("隧道回执读取失败: %v", err)
	}
	_ = c.SetDeadline(time.Time{})
	line = strings.TrimRight(line, "\r\n")
	switch {
	case strings.HasPrefix(line, "OK "):
		return c, strings.TrimSpace(strings.TrimPrefix(line, "OK ")), nil
	case strings.HasPrefix(line, "ERR "):
		_ = c.Close()
		return nil, "", fmt.Errorf("主程序拒绝隧道(%s): %s", host, strings.TrimPrefix(line, "ERR "))
	default:
		_ = c.Close()
		return nil, "", fmt.Errorf("隧道回执不认识(非 DLT1 服务?): %q", line)
	}
}

// dialFor：内容域无 SNI（干扰入口不存在，配方核心）、镜像 SNI=host——TLS 侧策略，
// TCP 侧一律向主程序要隧道。
func dialFor(svcAddr string, isContent bool, host string) (net.Conn, string, error) {
	conn, endpoint, err := dialTunnel(svcAddr, host)
	if err != nil {
		return nil, "", err
	}
	sni := ""
	if !isContent {
		sni = host
	}
	tlsC, err := utlsHandshake(conn, sni)
	if err != nil {
		return nil, "", err
	}
	return tlsC, endpoint, nil
}

// chanConn：通道的 h2 连接（一条隧道一条 TLS，一条 TLS 一条 h2 连接，片请求在其上顺序跑流）。
// pre 是通道建立时已建好的隧道+TLS 连接：首个请求直接用它（先建后给边界的"建"就是真建连）；
// 跟跳换 host / 连接死亡时 dialLeg 重拨（新隧道新 h2 连接，旧连接关闭）。
type chanConn struct {
	cc          *http2.ClientConn
	svcAddr     string
	isContentOf func(string) bool
	endpoint    string
}

func newChanConn(pre net.Conn, svcAddr string, isContentOf func(string) bool) (*chanConn, error) {
	cc, err := (&http2.Transport{}).NewClientConn(pre)
	if err != nil {
		_ = pre.Close()
		return nil, fmt.Errorf("h2 建连失败: %w", err)
	}
	return &chanConn{cc: cc, svcAddr: svcAddr, isContentOf: isContentOf}, nil
}

// dialLeg：跟跳换 host / 重拨——新隧道 + 新 TLS + 新 h2 连接，旧连接关闭。
func (c *chanConn) dialLeg(host string) error {
	c.close()
	conn, endpoint, err := dialTunnel(c.svcAddr, host)
	if err != nil {
		return err
	}
	sni := ""
	if !c.isContentOf(host) {
		sni = host
	}
	tlsC, err := utlsHandshake(conn, sni)
	if err != nil {
		return err
	}
	cc, err := (&http2.Transport{}).NewClientConn(tlsC)
	if err != nil {
		_ = tlsC.Close()
		return err
	}
	c.cc, c.endpoint = cc, endpoint
	return nil
}

// close：通道退场 / 换腿时关闭当前 h2 连接。
func (c *chanConn) close() {
	if c != nil && c.cc != nil {
		_ = c.cc.Close()
		c.cc = nil
	}
}
