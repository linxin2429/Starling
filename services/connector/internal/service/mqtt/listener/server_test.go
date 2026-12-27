package listener

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const localhost = "127.0.0.1:0"

type session struct {
	conn      net.Conn
	transport string
	chain     []*x509.Certificate
	started   time.Time
}

type handlerFunc func(context.Context, session) error

func (h handlerFunc) ServeConnection(ctx context.Context, c net.Conn, transport string, chain []*x509.Certificate, at time.Time) error {
	return h(ctx, session{c, transport, chain, at})
}

func config() conf.Config {
	cfg := conf.DefaultConfig()
	cfg.MQTT.TCPAddr = localhost
	cfg.MQTT.TLSAddr, cfg.MQTT.WSAddr, cfg.MQTT.WSSAddr = "", "", ""
	return cfg
}

func newServer(cfg conf.Config, clk clock.Clock, h handlerFunc) *Server {
	log := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	return New(cfg.MQTT, cfg.Admission, clk, log, telemetry.New(prometheus.NewRegistry()), h)
}

func start(t *testing.T, s *Server) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	ready, done := make(chan struct{}), make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = s.Run(ctx, func() { close(ready) })
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case <-done:
			require.NoError(t, result)
		case <-time.After(5 * time.Second):
			t.Fatal("取消后仍有未释放的连接")
		}
	})
	t.Cleanup(stop)
	select {
	case <-ready:
	case <-done:
		t.Fatalf("监听未就绪: %v", result)
	case <-time.After(5 * time.Second):
		t.Fatal("监听未就绪")
	}
	return stop
}

func tcpDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	dialer := net.Dialer{Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(4*time.Second)))
	return conn
}

func receive(t *testing.T, c <-chan session) session {
	t.Helper()
	select {
	case result := <-c:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("引擎未收到连接")
	}
	return session{}
}

func echo(incoming chan<- session) handlerFunc {
	return func(ctx context.Context, s session) error {
		select {
		case incoming <- s:
		case <-ctx.Done():
			return ctx.Err()
		}
		_, err := io.Copy(s.conn, s.conn)
		return err
	}
}

func assertClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	var b [1]byte
	n, err := conn.Read(b[:])
	require.Zero(t, n)
	require.Error(t, err)
	if e, ok := errors.AsType[net.Error](err); ok {
		require.False(t, e.Timeout(), "期望服务端主动关闭连接")
	}
}

func roundtrip(t *testing.T, c net.Conn) {
	t.Helper()
	send := []byte{0xc0, 0x00}
	_, err := c.Write(send)
	require.NoError(t, err)
	buf := make([]byte, len(send))
	_, err = io.ReadFull(c, buf)
	require.NoError(t, err)
	require.Equal(t, send, buf)
}

func TestStopAcceptingAndCancel(t *testing.T) {
	t.Parallel()
	incoming := make(chan session, 1)
	s := newServer(config(), clock.Real(), echo(incoming))
	require.Empty(t, s.Addr("ws"))
	stop := start(t, s)
	require.ErrorContains(t, s.Run(t.Context(), nil), "不可重复")
	addr := s.Addr("tcp")
	conn := tcpDial(t, addr)
	msg := receive(t, incoming)
	require.Equal(t, conn.LocalAddr().String(), msg.conn.RemoteAddr().String())
	require.Equal(t, "tcp", msg.transport)
	require.Empty(t, msg.chain)
	require.False(t, msg.started.IsZero())
	s.StopAccepting()
	s.StopAccepting()
	_, err := new(net.Dialer).DialContext(t.Context(), "tcp", addr)
	require.Error(t, err)
	roundtrip(t, conn)
	stop()
	assertClosed(t, conn)
	require.Empty(t, s.open)
}

func TestStartupChecks(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*conf.Config){
		"全部关闭":    func(c *conf.Config) { c.MQTT.TCPAddr = "" },
		"端口冲突":    func(c *conf.Config) { c.MQTT.WSAddr = "127.0.0.1:-1" },
		"总时限":     func(c *conf.Config) { c.MQTT.ConnectTimeout = 0 },
		"准入阈值":    func(c *conf.Config) { c.Admission.AcceptRate.Burst = 0 },
		"IP阈值":    func(c *conf.Config) { c.Admission.IP.Rate = 0 },
		"PROXY模式": func(c *conf.Config) { c.MQTT.ProxyProtocol.Mode = "allow" },
		"缺少网段":    func(c *conf.Config) { c.MQTT.ProxyProtocol.Mode = "require" },
		"非法网段": func(c *conf.Config) {
			c.MQTT.ProxyProtocol = conf.ProxyProtocol{Mode: "require", TrustedCIDRs: []string{"x"}}
		},
		"缺少证书": func(c *conf.Config) { c.MQTT.TLSAddr = localhost },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := config()
			mutate(&cfg)
			s := newServer(cfg, clock.Real(), echo(nil))
			err := s.Run(t.Context(), func() { t.Fatal("非法配置不应触发就绪") })
			require.Error(t, err)
			if addr := s.Addr("tcp"); addr != "" {
				_, err := new(net.Dialer).DialContext(t.Context(), "tcp", addr)
				require.Error(t, err)
			}
		})
	}
}

func TestUnexpectedListenerFailure(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.WSAddr = localhost
	s := newServer(cfg, clock.Real(), echo(nil))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := s.Run(ctx, func() { require.NoError(t, s.listeners["tcp"].Close()) })
	require.ErrorContains(t, err, "tcp 监听异常")
	require.ErrorIs(t, err, net.ErrClosed)
	_, err = new(net.Dialer).DialContext(t.Context(), "tcp", s.Addr("ws"))
	require.Error(t, err)
}

func TestConnectionLimit(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.MaxConnections = 1
	cfg.MQTT.MaxPendingConnects = 1
	calls := make(chan session, 3)
	s := newServer(cfg, clock.Real(), echo(calls))
	start(t, s)
	first := tcpDial(t, s.Addr("tcp"))
	roundtrip(t, first)
	_ = receive(t, calls)
	second := tcpDial(t, s.Addr("tcp"))
	roundtrip(t, second)
	_ = receive(t, calls)
	s.mu.Lock()
	full, clients := s.full, len(s.open)
	s.mu.Unlock()
	require.NotNil(t, full)
	require.Equal(t, 2, clients)
	third := tcpDial(t, s.Addr("tcp"))
	require.NoError(t, first.Close())
	roundtrip(t, third)
	require.Equal(t, third.LocalAddr().String(), receive(t, calls).conn.RemoteAddr().String())
}

func TestNodeRate(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.Admission.AcceptRate = ratelimit.Limit{Rate: 1, Burst: 1, Period: time.Second}
	calls := make(chan session, 2)
	clk := clock.NewFake(time.Now())
	s := newServer(cfg, clk, echo(calls))
	stop := start(t, s)
	one := tcpDial(t, s.Addr("tcp"))
	first := receive(t, calls)
	roundtrip(t, one)
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, time.Second, time.Millisecond)
	two := tcpDial(t, s.Addr("tcp"))
	clk.Advance(999 * time.Millisecond)
	require.Empty(t, calls)
	clk.Advance(time.Millisecond)
	second := receive(t, calls)
	require.Equal(t, time.Second, second.started.Sub(first.started))
	roundtrip(t, two)
	stop()
	require.Zero(t, clk.Waiters())
}

func TestIPRateIsSharedBeforeTransport(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.WSAddr = localhost
	cfg.Admission.IP = ratelimit.Limit{Rate: 1, Burst: 1, Period: time.Second}
	clk := clock.NewFake(time.Now())
	calls := make(chan session, 2)
	s := newServer(cfg, clk, echo(calls))
	start(t, s)
	roundtrip(t, tcpDial(t, s.Addr("tcp")))
	_ = receive(t, calls)
	// 第二条连接在读取任何 WS 升级请求之前即被拒绝。
	assertClosed(t, tcpDial(t, s.Addr("ws")))
	require.Empty(t, calls)
	clk.Advance(time.Second)
	roundtrip(t, tcpDial(t, s.Addr("tcp")))
}

func TestHandshakeDeadline(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.ConnectTimeout = 80 * time.Millisecond
	cfg.MQTT.WSAddr = localhost
	calls := make(chan session, 1)
	s := newServer(cfg, clock.Real(), echo(calls))
	start(t, s)
	for _, transport := range []string{"tcp", "ws"} {
		assertClosed(t, tcpDial(t, s.Addr(transport)))
	}
	require.Equal(t, "tcp", receive(t, calls).transport)
}
