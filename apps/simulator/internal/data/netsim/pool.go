package netsim

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
)

// Pool 是分片共享的拨号器。目标来自经过校验的 SDK 配置，禁止连接其他地址。
type Pool struct {
	targets map[string]target
	clk     clock.Clock
	next    atomic.Uint64
}

type target struct {
	endpoint string
	dialers  []*egress.Dialer
}

// NewPool 为各目标分别建立拨号策略，避免把一个目标的私网例外带给另一个目标。
func NewPool(endpoints []string, cidr string, clk clock.Clock) (*Pool, error) {
	addrs, err := sourceAddresses(cidr)
	if err != nil {
		return nil, err
	}
	pool := &Pool{targets: map[string]target{}, clk: clk}
	for _, endpoint := range endpoints {
		u, e := url.Parse(endpoint)
		if e != nil || u.Hostname() == "" || u.Port() == "" {
			return nil, errors.New("接入目标须指定主机和端口")
		}
		cfg := Policy(u.Hostname())
		policy, e := egress.NewPolicy(cfg)
		if e != nil {
			return nil, e
		}
		t := target{endpoint: endpoint}
		for _, ip := range addrs {
			opts := []egress.Option{egress.WithClock(clk)}
			if ip.IsValid() {
				opts = append(opts, egress.WithLocalAddr(ip))
			}
			t.dialers = append(t.dialers, egress.NewDialer(policy, opts...))
		}
		pool.targets[u.Host] = t
	}
	return pool, nil
}

func sourceAddresses(cidr string) ([]netip.Addr, error) {
	if cidr == "" {
		return []netip.Addr{{}}, nil
	}
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil {
		return nil, err
	}
	p := prefix.Masked()
	if p.Addr().Is4() && p.Addr().IsLoopback() {
		if p.Bits() < 16 {
			return nil, errors.New("回环地址池过大")
		}
		first := p.Addr()
		var result []netip.Addr
		for addr := first; p.Contains(addr); addr = addr.Next() {
			if p.Bits() < 31 && (addr == first || !p.Contains(addr.Next())) {
				continue
			}
			result = append(result, addr)
		}
		return result, nil
	}
	return localInterfaces(p)
}

func localInterfaces(p netip.Prefix) ([]netip.Addr, error) {
	interfaces, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	var local []netip.Addr
	for _, addr := range interfaces {
		host, e := netip.ParsePrefix(addr.String())
		if e == nil && p.Contains(host.Addr()) && !host.Addr().IsMulticast() && !host.Addr().IsUnspecified() {
			local = append(local, host.Addr())
		}
	}
	if len(local) == 0 {
		return nil, errors.New("source.cidr 中没有本地接口地址")
	}
	return local, nil
}

// CheckFD 检查连接和文件所需的描述符上限。
func CheckFD(devices int) error {
	var limit unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limit); err != nil {
		return err
	}
	required := uint64(max(0, devices))
	required += (required+9)/10 + 1024
	if limit.Cur < required {
		return fmt.Errorf("文件描述符上限为 %d，至少需要 %d", limit.Cur, required)
	}
	return nil
}

// Link 是一个设备独享的连接控制器。每次重新拨号建立新的连接状态。
type Link struct {
	pool *Pool
	mu   sync.Mutex
	conn *controlled
}

// Link 为一台设备提供受控连接。
func (p *Pool) Link() *Link { return &Link{pool: p} }

// Dial 是交给 SDK 的 TCP 连接函数。TLS 和 WebSocket 握手仍由 SDK 实现。
func (l *Link) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	t, ok := l.pool.targets[address]
	if !ok {
		return nil, errors.New("未配置的接入地址")
	}
	index := (l.pool.next.Add(1) - 1) % uint64(len(t.dialers))
	c, err := t.dialers[index].DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	conn := &controlled{Conn: c, endpoint: t.endpoint, clk: l.pool.clk}
	l.mu.Lock()
	l.conn = conn
	l.mu.Unlock()
	return conn, nil
}

// Mute 同时停止向平台写出和向 SDK 交付字节，仍一直读到平台断开底层连接。
func (l *Link) Mute() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil || l.conn.closed.Load() != 0 {
		return false
	}
	l.conn.muted.Store(true)
	return true
}

// Reset 以 SO_LINGER=0 直接关闭 TCP，模拟没有 DISCONNECT 包的掉线。
func (l *Link) Reset() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return net.ErrClosed
	}
	sock, ok := l.conn.Conn.(*net.TCPConn)
	if !ok {
		return errors.New("模拟器底层必须是 TCP 连接")
	}
	if err := sock.SetLinger(0); err != nil {
		return err
	}
	return l.conn.Close()
}

// Closed 返回 SDK 当前连接的目标、传输层关闭时刻和关闭方，供订阅失败与静默断开记账。
func (l *Link) Closed() (string, int64, string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return "", 0, ""
	}
	v := l.conn.closed.Load()
	if v < 0 {
		return l.conn.endpoint, -v, "server"
	}
	return l.conn.endpoint, v, "sim"
}

type controlled struct {
	net.Conn
	endpoint string
	clk      clock.Clock
	muted    atomic.Bool
	closed   atomic.Int64
}

func (c *controlled) Read(p []byte) (int, error) {
	for {
		n, err := c.Conn.Read(p)
		if err != nil {
			var ne net.Error
			if !errors.As(err, &ne) || !ne.Timeout() {
				c.closed.CompareAndSwap(0, -c.clk.Now().UnixMilli())
			}
		}
		if !c.muted.Load() {
			return n, err
		}
		if err != nil || n == 0 {
			return 0, err
		}
	}
}

func (c *controlled) Write(p []byte) (int, error) {
	if c.muted.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

func (c *controlled) Close() error {
	c.closed.CompareAndSwap(0, c.clk.Now().UnixMilli())
	return c.Conn.Close()
}
