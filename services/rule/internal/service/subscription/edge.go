package subscription

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/sync/errgroup"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/httpx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

const (
	// Protocol 是唯一受支持的托管订阅子协议。
	Protocol    = "iot.rule.subscription.v1"
	maxInbound  = 32 << 10
	maxQueued   = 2 << 20
	maxTotal    = 64 << 20
	maxSessions = 256
	maxFrames   = 4
)

// Listener 管理 HTTP 监听器和已升级的会话。HTTP Shutdown 不会自行等待已劫持的套接字。
type Listener struct {
	server *httpx.Server
	edge   *edge
}

type edge struct {
	api      *Service
	metrics  *observe.Metrics
	log      *slog.Logger
	mu       sync.Mutex
	users    int
	sessions int
	pending  int
	closing  bool
	drain    chan struct{}
	active   sync.WaitGroup
}

// NewListener 独立监听由可信代理转入的 WSS 升级请求。
func NewListener(api *Service, addr string, trusted httpx.TrustedProxies,
	m *observe.Metrics, log *slog.Logger,
) *Listener {
	e := &edge{api: api, metrics: m, log: log, drain: make(chan struct{})}
	cfg := httpx.DefaultServerConfig()
	cfg.Addr, cfg.WriteTimeout, cfg.ReadTimeout = addr, 0, 0
	cfg.MaxHeaderBytes = maxInbound
	server := httpx.NewServer("rule-subscription", cfg, httpx.ClientIP(trusted)(e), log)
	return &Listener{server: server, edge: e}
}

// Name 返回组件标识。
func (l *Listener) Name() string { return l.server.Name() }

// Check 仅在已监听且未排空时可接收新连接。
func (l *Listener) Check(context.Context) error {
	l.edge.mu.Lock()
	defer l.edge.mu.Unlock()
	if l.server.Addr() == "" || l.edge.closing {
		return biz.ErrUnavailable
	}
	return nil
}

// Run 在排空时同时停止新升级并向已建立会话发出关闭信号。
func (l *Listener) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return l.server.Run(ctx) })
	group.Go(func() error {
		<-ctx.Done()
		l.edge.mu.Lock()
		l.edge.closing = true
		close(l.edge.drain)
		l.edge.mu.Unlock()
		l.edge.active.Wait()
		return nil
	})
	return group.Wait()
}

func (e *edge) admit() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.users >= maxSessions || e.closing {
		return false
	}
	e.users++

	e.active.Add(1)
	return true
}

func (e *edge) leave() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.users--

	e.active.Done()
}

func (e *edge) authenticated(delta int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sessions += delta
	e.metrics.SubSessions(e.sessions)
}

func validateUpgrade(r *http.Request) (biz.Key, string, error) {
	ctx := r.Context()
	ip := httpx.ClientAddrFrom(ctx)
	if !httpx.ClientHTTPSFrom(ctx) || !ip.IsValid() || ip.Zone() != "" {
		return biz.Key{}, "", biz.ErrDenied
	}
	if r.Method != http.MethodGet || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" {
		return biz.Key{}, "", biz.ErrInvalid
	}
	for _, name := range []string{"Cookie", "Origin", "Authorization", "Proxy-Authorization"} {
		if len(r.Header.Values(name)) != 0 {
			return biz.Key{}, "", biz.ErrDenied
		}
	}
	protocols := r.Header.Values("Sec-WebSocket-Protocol")
	path, ok := strings.CutPrefix(r.URL.Path, "/ws/v1/")
	if !ok || len(protocols) != 1 || protocols[0] != Protocol {
		return biz.Key{}, "", biz.ErrInvalid
	}
	k, err := groupKey(path)
	return k, ip.Unmap().String(), err
}

func (e *edge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	k, ip, err := validateUpgrade(r)
	if err != nil {
		http.Error(w, "invalid subscription upgrade", http.StatusForbidden)
		return
	}
	if !e.admit() {
		http.Error(w, "subscription capacity exhausted", http.StatusTooManyRequests)
		return
	}
	defer e.leave()
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols: []string{Protocol}, CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(maxInbound)
	ctx := context.WithoutCancel(r.Context())
	session := &socket{edge: e, conn: conn, send: make(chan packet, maxFrames), pull: make(chan request, 1)}
	if !session.handshake(ctx, k, ip) {
		return
	}
	e.authenticated(1)
	defer e.authenticated(-1)
	defer e.api.Domain.Close(ctx, session.auth)
	session.run(ctx)
}

func (s *socket) shutdown(status websocket.StatusCode) {
	if status == 0 {
		status = websocket.StatusNormalClosure
	}
	if err := s.conn.Close(status, ""); err != nil && !errors.Is(err, net.ErrClosed) {
		s.edge.log.Debug("订阅客户端关闭未完成", "status", int(status))
	}
}

// 在读首帧和核实绑定期间共用三秒期限。先发送关闭码再取消读，避免超时直接切断 TCP。
func (s *socket) handshake(ctx context.Context, k biz.Key, ip string) bool {
	limited, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	timer := s.edge.api.Clock.NewTimer(3 * time.Second)
	defer timer.Stop()
	var worker errgroup.Group
	var frame *v1.ClientFrame
	var status websocket.StatusCode
	read := make(chan struct{})
	worker.Go(func() error {
		frame, status = s.read(ctx)
		close(read)
		return nil
	})
	var result websocket.StatusCode
	select {
	case <-read:
		result = status
		if status == 0 {
			result = s.open(limited, k, ip, frame)
		}
	case <-s.edge.drain:
		result = websocket.StatusGoingAway
	case <-limited.Done():
		result = websocket.StatusPolicyViolation
	case <-timer.C():
		result = websocket.StatusPolicyViolation
	}
	if result != 0 {
		s.shutdown(result)
	}
	if err := worker.Wait(); err != nil {
		s.edge.log.Warn("订阅首帧读取收尾失败")
	}
	return result == 0
}

// 不接受二次 open 或携带其他操作的首帧。
func (s *socket) open(ctx context.Context, k biz.Key, ip string, frame *v1.ClientFrame) websocket.StatusCode {
	if frame.GetOpen() == nil || frame.GetRequestId() != "" {
		return websocket.StatusProtocolError
	}
	auth, p, err := s.edge.api.Domain.Open(ctx, k, ip, frame.GetOpen().GetTicket())
	if err != nil {
		return websocket.StatusPolicyViolation
	}
	s.auth = auth
	if ctx.Err() != nil || !s.edge.api.Domain.Writable(p) {
		s.edge.api.Domain.Close(ctx, auth)
		return websocket.StatusPolicyViolation
	}
	if status := s.offer(ready(auth), p, false); status != 0 {
		s.edge.api.Domain.Close(ctx, auth)
		return status
	}
	return 0
}
