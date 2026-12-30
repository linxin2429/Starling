// Package listener 接受设备的 TCP、TLS、WS 与 WSS 连接并交给 MQTT 引擎。
package listener

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Handler 从 CONNECT 接管连接，直到下线清理完成才返回。chain 从叶证书起，未提供客户端证书时为空。
type Handler interface {
	ServeConnection(ctx context.Context, conn net.Conn, transport string,
		chain []*x509.Certificate, started time.Time,
	) error
}

// Server 在全部设备监听之间共享节点接入速率、IP 名额、连接上限与当前 TLS 配置。
type Server struct {
	cfg              conf.MQTT
	limits           conf.Admission
	clk              clock.Clock
	log              *telemetry.Logger
	metrics          *telemetry.Metrics
	handler          Handler
	tls              certificates
	trusted          []netip.Prefix
	nodeRate, ipRate *ratelimit.Local

	mu           sync.Mutex
	cancelAccept context.CancelFunc
	stopped      bool
	listeners    map[string]net.Listener
	open         map[net.Conn]struct{}
	full         chan struct{}
}

// New 创建监听组件，文件与端口在 Run 时打开。
func New(cfg conf.MQTT, limits conf.Admission, clk clock.Clock, log *telemetry.Logger,
	metrics *telemetry.Metrics, h Handler,
) *Server {
	return &Server{
		cfg: cfg, limits: limits, clk: clk, log: log, metrics: metrics, handler: h,
		nodeRate:  ratelimit.NewLocal(1, ratelimit.WithClock(clk)),
		ipRate:    ratelimit.NewLocal(100000, ratelimit.WithClock(clk)),
		listeners: make(map[string]net.Listener),
		open:      make(map[net.Conn]struct{}),
	}
}

// SetSecretPolicy 在 Run 前为预发布和生产环境设置凭据策略，初次加载和热更新执行相同的检查。
func (s *Server) SetSecretPolicy(policy pkgconf.SecretPolicy) {
	s.tls.policy = &policy
}

// Addr 返回指定传输绑定的实际地址，未绑定时返回空字符串。
func (s *Server) Addr(transport string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ln := s.listeners[transport]; ln != nil {
		return ln.Addr().String()
	}
	return ""
}

// StopAccepting 停止四个入口与准入等待。已交给引擎的连接可继续处理在途消息和有序下线。
func (s *Server) StopAccepting() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	s.stopped = true
	if s.cancelAccept != nil {
		s.cancelAccept()
	}
	for _, ln := range s.listeners {
		// 关闭监听只用于唤醒阻塞的 Accept。
		_ = ln.Close()
	}
}

// Run 在所有监听成功后报告就绪。停止准入后继续等待 ctx 取消，再关闭并回收剩余连接。
func (s *Server) Run(ctx context.Context, ready func()) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	accept, stop := context.WithCancel(run)
	defer stop()
	s.mu.Lock()
	if s.cancelAccept != nil || s.stopped {
		s.mu.Unlock()
		return errors.New("mqtt: 监听组件不可重复启动")
	}
	s.cancelAccept = stop
	s.mu.Unlock()
	defer s.StopAccepting()

	if err := s.prepare(accept); err != nil {
		return err
	}
	var loops, workers sync.WaitGroup
	failures := make(chan error, len(s.listeners))
	for transport, ln := range s.listeners {
		loops.Go(func() {
			err := s.accept(accept, run, transport, ln, &workers)
			if err != nil && accept.Err() == nil {
				failures <- fmt.Errorf("mqtt: %s 监听异常: %w", transport, err)
			}
		})
	}
	if s.tls.current.Load() != nil {
		loops.Go(func() { s.watchTLS(accept) })
	}
	if ready != nil {
		ready()
	}
	var err error
	select {
	case <-ctx.Done():
	case err = <-failures:
	}
	cancel()
	s.StopAccepting()
	// 全部 Accept 循环退出后，不再有新连接登记或向 workers 添加任务。
	loops.Wait()
	s.mu.Lock()
	for c := range s.open {
		_ = c.Close()
	}
	s.mu.Unlock()
	workers.Wait()
	return err
}

func (s *Server) prepare(ctx context.Context) error {
	if s.handler == nil || s.clk == nil || s.log == nil || s.metrics == nil {
		return errors.New("mqtt: 监听组件缺少必要依赖")
	}
	if s.cfg.ConnectTimeout <= 0 || s.cfg.MaxConnections <= 0 ||
		s.cfg.MaxPendingConnects <= 0 || s.cfg.MaxConnections > math.MaxInt-s.cfg.MaxPendingConnects {
		return errors.New("mqtt: 连接上限和连接超时必须为正")
	}
	if err := errors.Join(s.limits.AcceptRate.Validate(), s.limits.IP.Validate()); err != nil {
		return fmt.Errorf("mqtt: 准入限额: %w", err)
	}
	trusted, err := trustedProxies(s.cfg.ProxyProtocol)
	if err != nil {
		return err
	}
	s.trusted = trusted
	if s.cfg.TLSAddr != "" || s.cfg.WSSAddr != "" {
		if _, err := s.tls.reload(s.cfg.TLS, s.clk); err != nil {
			return fmt.Errorf("mqtt: 加载 TLS 配置: %w", err)
		}
	}
	return s.bind(ctx)
}

func (s *Server) bind(ctx context.Context) error {
	endpoints := []struct{ transport, addr string }{
		{"tcp", s.cfg.TCPAddr}, {"tls", s.cfg.TLSAddr}, {"ws", s.cfg.WSAddr}, {"wss", s.cfg.WSSAddr},
	}
	var config net.ListenConfig
	for _, ep := range endpoints {
		if ep.addr == "" {
			continue
		}
		ln, err := config.Listen(ctx, "tcp", ep.addr)
		if err != nil {
			return fmt.Errorf("mqtt: 监听 %s: %w", ep.transport, err)
		}
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			_ = ln.Close()
			return errors.New("mqtt: 已停止接受连接")
		}
		s.listeners[ep.transport] = ln
		s.mu.Unlock()
	}
	if len(s.listeners) == 0 {
		return errors.New("mqtt: 没有启用设备端口")
	}
	return nil
}

func (s *Server) waitAccept(ctx context.Context) bool {
	for ctx.Err() == nil {
		s.mu.Lock()
		full := s.full
		s.mu.Unlock()
		if full != nil {
			select {
			case <-ctx.Done():
				return false
			case <-full:
				continue
			}
		}
		res, err := ratelimit.Allow(ctx, s.nodeRate, "accept", s.limits.AcceptRate)
		if err != nil {
			s.log.Failure(ctx, "accept_rate", err)
			return false
		}
		if res.Allowed {
			return true
		}
		timer := s.clk.NewTimer(res.RetryAfter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C():
		}
	}
	return false
}

func (s *Server) accept(ctx, run context.Context, transport string, ln net.Listener, workers *sync.WaitGroup) error {
	// 同一监听入口的连接共享传输名，避免在每个读循环的闭包中重复保存。
	entry := &struct {
		*Server
		transport string
	}{s, transport}
	for s.waitAccept(ctx) {
		conn, err := ln.Accept()
		if err != nil {
			return fmt.Errorf("接受 TCP 连接: %w", err)
		}
		started := s.clk.Now()
		if !s.register(conn) {
			_ = conn.Close()
			continue
		}
		workers.Go(func() {
			defer entry.release(conn)
			stream, chain, err := entry.handshake(run, conn, entry.transport, started)
			if err == nil {
				err = entry.handler.ServeConnection(run, stream, entry.transport, chain, started)
			}
			if err != nil {
				entry.logClose(run, entry.transport, err)
			}
		})
	}
	return nil
}

func (s *Server) logClose(ctx context.Context, transport string, err error) {
	if ctx.Err() == nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		// 传输错误可能带有设备提供的报文字段。引擎按协议记录结果，此处仅记录错误类型。
		s.log.DebugContext(ctx, "设备连接关闭", "transport", transport, "error_type", fmt.Sprintf("%T", err))
	}
}

func (s *Server) register(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 其他端口可能已在 Accept 返回前占用最后一个名额。
	if s.stopped || s.full != nil {
		return false
	}
	s.open[conn] = struct{}{}
	if len(s.open) == s.cfg.MaxConnections+s.cfg.MaxPendingConnects {
		s.full = make(chan struct{})
	}
	return true
}

func (s *Server) release(conn net.Conn) {
	_ = conn.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.open, conn)
	if s.full != nil {
		close(s.full)
		s.full = nil
	}
}
