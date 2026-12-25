// 通道连接：纯镜像模式下，CLI 自己用 Go 标准 TLS + ALPN h2 直连镜像域名 443。
// 选 IP/系统 DNS 由 Go net 负责；握手后直接把明文 h2 连接交给 http2.Transport。
// 不用 BoringSSL：Cloudflare 镜像对 BoringSSL 的大响应体会提前收尾（实测），
// 同一镜像换 Go 标准 TLS + h2 则 13MB 完整（实测）。
package main

import (
	"crypto/tls"
	"fmt"
	"net"
	"time"

	"golang.org/x/net/http2"
)

const (
	dialTimeout = 3 * time.Second
	tlsTimeout  = 3 * time.Second
)

// browserUA：恒定浏览器 UA（对齐 upstream.rs BROWSER_UA）。
const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

// dialTunnel：拨镜像域名 443，Go 标准 TLS + ALPN h2 握手，返回已握手的明文 h2 连接。
func dialTunnel(host string) (net.Conn, string, error) {
	raw, err := (&net.Dialer{Timeout: dialTimeout}).Dial("tcp", net.JoinHostPort(host, "443"))
	if err != nil {
		return nil, "", fmt.Errorf("镜像拨号失败(%s): %v", host, err)
	}
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	tlsC := tls.Client(raw, &tls.Config{
		ServerName:         host,
		InsecureSkipVerify: true,
		NextProtos:         []string{"h2"},
	})
	_ = tlsC.SetDeadline(time.Now().Add(tlsTimeout))
	if err := tlsC.Handshake(); err != nil {
		_ = raw.Close()
		return nil, "", fmt.Errorf("镜像 TLS 握手失败(%s): %v", host, err)
	}
	_ = tlsC.SetDeadline(time.Time{})
	if proto := tlsC.ConnectionState().NegotiatedProtocol; proto != "h2" {
		_ = tlsC.Close()
		return nil, "", fmt.Errorf("镜像未协商出 h2(%s): %q", host, proto)
	}
	return tlsC, "system-dns", nil
}

// chanConn：通道的 h2 连接（一条镜像 TLS 一条 h2 连接，片请求在其上顺序跑流）。
// pre 是通道建立时已建好的明文 h2 连接；跟跳换 host / 连接死亡时 dialLeg 重拨。
type chanConn struct {
	cc       *http2.ClientConn
	endpoint string
}

func newChanConn(pre net.Conn) (*chanConn, error) {
	cc, err := (&http2.Transport{}).NewClientConn(pre)
	if err != nil {
		_ = pre.Close()
		return nil, fmt.Errorf("h2 建连失败: %w", err)
	}
	return &chanConn{cc: cc}, nil
}

// dialLeg：跟跳换 host / 重拨——新镜像 TLS + 新 h2 连接，旧连接关闭。
func (c *chanConn) dialLeg(host string) error {
	c.close()
	conn, endpoint, err := dialTunnel(host)
	if err != nil {
		return err
	}
	cc, err := (&http2.Transport{}).NewClientConn(conn)
	if err != nil {
		_ = conn.Close()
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
