// 通道连接：通过 Windows Named Pipe 向主程序 TLS Broker 申请一条已完成握手的明文 h2 通道。
// 控制管道 \\.\pipe\GitPort.Broker 收发 Acquire 请求，主程序按路由表完成 BoringSSL 握手
// （表内无 SNI+h2、表外带 SNI+h2），返回 \\.\pipe\GitPort.Lease.<id> 数据管道名；
// CLI 连上数据管道后直接跑 HTTP/2，不做 TLS 握手、不认路由表、不认镜像。
// 控制管道随 CLI 进程保持打开；关闭即主程序释放该 CLI 名下全部租约。
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/Microsoft/go-winio"
	"golang.org/x/net/http2"
)

const (
	brokerControlPipe = `\\.\pipe\GitPort.Broker`
	lineTimeout       = 5 * time.Second
)

var dialPipeTimeout = 2 * time.Second

// browserUA：恒定浏览器 UA（对齐 upstream.rs BROWSER_UA）。
const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

type brokerReply struct {
	OK      bool   `json:"ok"`
	Pipe    string `json:"pipe"`
	ALPN    string `json:"alpn"`
	PeerIP  string `json:"peer_ip"`
	Error   string `json:"error"`
}

var (
	brokerMu   sync.Mutex
	brokerCtrl net.Conn // 控制管道，CLI 退出时才关
)

// CloseBroker：CLI 退出时关闭控制管道，主程序据此清理全部租约。
func CloseBroker() {
	brokerMu.Lock()
	defer brokerMu.Unlock()
	if brokerCtrl != nil {
		_ = brokerCtrl.Close()
		brokerCtrl = nil
	}
}

// dialTunnel：向主程序申请一条到 host:443 的已握手明文 h2 通道，返回数据管道连接与对端 IP。
func dialTunnel(host string) (net.Conn, string, error) {
	brokerMu.Lock()
	if brokerCtrl == nil {
		c, err := winio.DialPipe(brokerControlPipe, &dialPipeTimeout)
		if err != nil {
			brokerMu.Unlock()
			return nil, "", fmt.Errorf("主程序 TLS Broker 不可达(未启动?): %v", err)
		}
		brokerCtrl = c
	}
	ctrl := brokerCtrl
	req, _ := json.Marshal(struct {
		Op   string `json:"op"`
		Host string `json:"host"`
	}{Op: "acquire", Host: host})
	_ = ctrl.SetDeadline(time.Now().Add(lineTimeout))
	_, err := fmt.Fprintf(ctrl, "%s\n", req)
	if err != nil {
		_ = ctrl.Close()
		brokerCtrl = nil
		brokerMu.Unlock()
		return nil, "", fmt.Errorf("通道请求发送失败: %v", err)
	}
	line, err := bufio.NewReader(ctrl).ReadString('\n')
	if err != nil {
		_ = ctrl.Close()
		brokerCtrl = nil
		brokerMu.Unlock()
		return nil, "", fmt.Errorf("通道回执读取失败: %v", err)
	}
	_ = ctrl.SetDeadline(time.Time{})
	brokerMu.Unlock()

	var rep brokerReply
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &rep); err != nil {
		return nil, "", fmt.Errorf("通道回执不认识(非 TLS Broker?): %q", line)
	}
	if !rep.OK {
		return nil, "", fmt.Errorf("主程序拒绝通道(%s): %s", host, rep.Error)
	}
	if rep.ALPN != "h2" || rep.Pipe == "" {
		return nil, "", fmt.Errorf("主程序返回的通道协议不符(alpn=%q)", rep.ALPN)
	}
	conn, err := winio.DialPipe(rep.Pipe, &dialPipeTimeout)
	if err != nil {
		return nil, "", fmt.Errorf("数据管道连接失败(%s): %v", rep.Pipe, err)
	}
	return conn, rep.PeerIP, nil
}

// chanConn：通道的 h2 连接（一条租约一条明文 h2 连接，片请求在其上顺序跑流）。
// pre 是通道建立时已建好的明文 h2 流；跟跳换 host / 连接死亡时 dialLeg 重拨新租约。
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

// dialLeg：跟跳换 host / 重拨——新租约 + 新 h2 连接，旧连接关闭。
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
