package push

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	chaos "github.com/linxin2429/Starling/test/chaos/push"
)

// maxDials 限制同时进行的建连。指定源地址的 bind 在 WSL 镜像网络中要等待宿主机核对端口，每个等待中的调用占用
// 一个线程，1 万个客户端同时建连会超过 Go 进程的线程上限。
const maxDials = 512

// 三个槽位共用启动脚本的端口配置。尚未启动或已退出的槽位直接跳过，
// 避免在滚动替换期间把登录令牌发送到恰好占用了空闲端口的其他进程。
type targets struct {
	ports     chaos.Ports
	active    [3]atomic.Bool
	endpoints []string
	dials     chan struct{}
}

func newTargets(ports chaos.Ports) *targets {
	t := &targets{ports: ports, dials: make(chan struct{}, maxDials)}
	for slot := range t.active {
		t.endpoints = append(t.endpoints, "http://"+ports.HTTPAddr(slot))
	}
	return t
}

func (t *targets) address(target string, proxy, probe bool) (string, error) {
	host, _, err := net.SplitHostPort(target)
	if err != nil || host != "127.0.0.1" {
		return "", errors.New("推送压测只允许本机服务地址")
	}
	for slot := range t.active {
		if target != t.ports.HTTPAddr(slot) {
			continue
		}
		switch {
		case proxy && t.active[0].Load():
			return t.ports.ProxyAddr(), nil
		case probe && !proxy && t.active[1].Load():
			// 旧连接可能仍在副本 0 等待超时，由副本 1 承接重连，不放宽配额。
			return t.ports.HTTPAddr(1), nil
		case !probe && !proxy && t.active[slot].Load():
			return target, nil
		}
		return "", syscall.ECONNREFUSED
	}
	return "", errors.New("推送端口不属于当前场景")
}

type wire struct {
	targets *targets
	page    page
	clk     clock.Clock
	probe   bool
	reduce  atomic.Bool
	proxy   atomic.Bool
	mu      sync.Mutex
	lost    []net.Conn
}

// release 在场景结束时关闭经代理建立的连接。
func (w *wire) release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.lost {
		_ = c.Close()
	}
}

// 每个源地址只绑定回环网段，不使用环境中的 HTTP 代理。
func (w *wire) client() *http.Client {
	return &http.Client{
		Transport:     &http.Transport{DialContext: w.dial},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (w *wire) dial(ctx context.Context, _, target string) (net.Conn, error) {
	proxy := w.proxy.Load()
	target, err := w.targets.address(target, proxy, w.probe)
	if err != nil {
		return nil, err
	}
	select {
	case w.targets.dials <- struct{}{}:
		defer func() { <-w.targets.dials }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	d := net.Dialer{LocalAddr: w.page.source(), Timeout: 5 * time.Second}
	c, err := d.DialContext(ctx, "tcp4", target)
	if err != nil {
		return nil, err
	}
	if proxy {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.lost = append(w.lost, c)
		return lostConn{c}, nil
	}
	if w.page.pace == normal {
		return c, nil
	}
	// 给慢读连接一个有界接收缓冲，避免回环链路自动扩窗掩盖应用停止读取。
	if tcp, ok := c.(*net.TCPConn); ok {
		if err := tcp.SetReadBuffer(16 << 10); err != nil {
			return nil, errors.Join(err, c.Close())
		}
	}
	return &limitedConn{Conn: c, w: w, done: make(chan struct{})}, nil
}

// lostConn 模拟网络中断的客户端。放弃连接时只结束本地读写，不发送 FIN，服务端必须自行发现断开。
// 直接关闭套接字时，代理会把关闭转给服务端。
type lostConn struct{ net.Conn }

func (c lostConn) Close() error { return c.SetDeadline(time.Unix(1, 0)) }

type limitedConn struct {
	net.Conn
	w    *wire
	done chan struct{}
	once sync.Once
}

// 在订阅确认以后再降速，握手与首次授权使用正常带宽。
func (c *limitedConn) Read(p []byte) (int, error) {
	if !c.w.reduce.Load() {
		return c.Conn.Read(p)
	}
	if c.w.page.pace == stopped {
		<-c.done
		return 0, net.ErrClosed
	}
	n, err := c.Conn.Read(p)
	if n <= 0 {
		return n, err
	}
	d := time.Duration(n) * time.Second / 30000
	select {
	case <-c.done:
		return 0, net.ErrClosed
	case <-c.w.clk.After(d):
		return n, err
	}
}

func (c *limitedConn) Close() error {
	c.once.Do(func() { close(c.done) })
	return c.Conn.Close()
}
