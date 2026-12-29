package lwm2m

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	piondtls "github.com/pion/dtls/v3"
	"github.com/plgd-dev/go-coap/v3/dtls"
	dtlsServer "github.com/plgd-dev/go-coap/v3/dtls/server"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
	coapNet "github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/udp"
	udpClient "github.com/plgd-dev/go-coap/v3/udp/client"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	pkglog "github.com/linxin2429/Starling/pkg/log"
)

// 编译期断言：go-coap 的 UDP/DTLS 连接实现 mux.Conn，下行操作统一面向 mux.Conn。
var _ mux.Conn = (*udpClient.Conn)(nil)

// Config 是服务端原型的配置。
type Config struct {
	// UDPAddr 是 CoAP over UDP 监听地址，例如 "0.0.0.0:5683"；为空表示不启用。
	UDPAddr string
	// DTLSAddr 是 CoAP over DTLS 监听地址，例如 "0.0.0.0:5684"；为空表示不启用，启用时必须提供 PSK。
	DTLSAddr string
	// PSK 是 DTLS-PSK 凭据表；为 nil 时不做 endpoint 与身份的绑定校验。
	PSK PSKStore
	// DTLSConnectionID 为 true 时启用 DTLS 1.2 Connection ID（RFC 9146），服务端生成 8 字节 CID。
	DTLSConnectionID bool
	// DTLSHandshakeTimeout 是 DTLS 握手超时，缺省 30 秒。PSK 错误时客户端的 Finished 无法解密，
	// 按 RFC 6347 §4.1.2.7 静默丢弃而不回告警，服务端只能靠该超时释放握手状态。
	DTLSHandshakeTimeout time.Duration
	// ExpiryGrace 是 lifetime 之外的宽限期，缺省 2 秒。
	ExpiryGrace time.Duration
	// SweepInterval 是过期清理的扫描间隔，缺省 1 秒。
	SweepInterval time.Duration
	// InactivityTimeout 是 go-coap 连接的不活跃超时，缺省为 DefaultLifetime + ExpiryGrace。超时后连接被关闭：
	// UDP 下行时按地址重建（原连接上的观察随之失效），DTLS 只能等客户端重新握手。因此它不应小于注册的
	// lifetime + 宽限期；注册或更新的 lifetime 超过它时服务端会记录告警日志。
	InactivityTimeout time.Duration
	// OnEvent 接收注册生命周期事件；在 CoAP 处理协程或清理协程中同步调用，不能阻塞。
	OnEvent func(Event)
}

func (c Config) withDefaults() Config {
	if c.DTLSHandshakeTimeout <= 0 {
		c.DTLSHandshakeTimeout = 30 * time.Second
	}
	if c.ExpiryGrace <= 0 {
		c.ExpiryGrace = 2 * time.Second
	}
	if c.SweepInterval <= 0 {
		c.SweepInterval = time.Second
	}
	if c.InactivityTimeout <= 0 {
		c.InactivityTimeout = DefaultLifetime + c.ExpiryGrace
	}
	if c.OnEvent == nil {
		c.OnEvent = func(Event) {}
	}
	return c
}

// EventType 是注册生命周期事件类型。
type EventType string

// 注册生命周期事件。
const (
	EventRegistered   EventType = "registered"
	EventUpdated      EventType = "updated"
	EventDeregistered EventType = "deregistered"
	EventExpired      EventType = "expired"
	EventReplaced     EventType = "replaced"
	// EventRejected 表示注册因安全绑定校验失败被拒绝（4.03），Registration 只有 Endpoint 与 Addr。
	EventRejected EventType = "rejected"
)

// Event 是一次注册生命周期变化。
type Event struct {
	Type         EventType
	Registration Registration
	At           time.Time
}

// session 记录与注册关联的传输层连接，用于服务端发起的下行请求。
type session struct {
	conn mux.Conn
	addr net.Addr
}

// Server 是 LwM2M 服务端原型：注册接口 + 设备管理下行操作。
type Server struct {
	cfg      Config
	clk      clock.Clock
	logger   *slog.Logger
	registry *Registry

	udpLn   *coapNet.UDPConn
	udpSrv  *udpServer.Server
	dtlsLn  *coapNet.DTLSListener
	dtlsSrv *dtlsServer.Server

	mu           sync.Mutex
	sessions     map[string]*session                  // 注册标识 → 会话
	observations map[string]map[*Observation]struct{} // 注册标识 → 该注册上进行中的观察

	// bg 跟踪注册失效时异步取消观察的协程；每个协程都带超时，Run 返回前等待它们结束。
	bg sync.WaitGroup

	handshakeFailures atomic.Int64
}

// Listen 按配置创建监听并返回服务端；调用 Run 开始处理请求。
func Listen(cfg Config, clk clock.Clock, logger *slog.Logger) (*Server, error) {
	cfg = cfg.withDefaults()
	if cfg.UDPAddr == "" && cfg.DTLSAddr == "" {
		return nil, errorx.InvalidArgument("LWM2M_INVALID_CONFIG", "UDPAddr 与 DTLSAddr 至少配置一个")
	}
	if cfg.DTLSAddr != "" && cfg.PSK == nil {
		return nil, errorx.InvalidArgument("LWM2M_INVALID_CONFIG", "启用 DTLS 时必须提供 PSK 凭据表")
	}
	s := &Server{
		cfg:          cfg,
		clk:          clk,
		logger:       logger,
		registry:     NewRegistry(clk, cfg.ExpiryGrace),
		sessions:     map[string]*session{},
		observations: map[string]map[*Observation]struct{}{},
	}
	router := s.router()
	onErr := func(err error) { s.logger.Debug("coap 错误", pkglog.Err(err)) }
	inactive := options.WithInactivityMonitor(cfg.InactivityTimeout, func(cc *udpClient.Conn) { _ = cc.Close() })
	if cfg.UDPAddr != "" {
		ln, err := coapNet.NewListenUDP("udp", cfg.UDPAddr)
		if err != nil {
			return nil, errorx.Unavailable("LWM2M_LISTEN_FAILED", "UDP 监听失败").WithCause(err)
		}
		s.udpLn = ln
		s.udpSrv = udp.NewServer(options.WithMux(router), options.WithErrors(onErr), inactive)
	}
	if cfg.DTLSAddr != "" {
		//nolint:staticcheck // 与 Leshan 的 PSK、Connection ID 互通在 pion/dtls v3 上验证（ADR-0021），改用 v4 须重新验证。
		dtlsCfg := coapNet.NewDTLSServerOptions(s.dtlsOptions()...)
		ln, err := coapNet.NewDTLSListener("udp", cfg.DTLSAddr, dtlsCfg)
		if err != nil {
			s.closeListeners()
			return nil, errorx.Unavailable("LWM2M_LISTEN_FAILED", "DTLS 监听失败").WithCause(err)
		}
		s.dtlsLn = ln
		s.dtlsSrv = dtls.NewServer(options.WithMux(router), options.WithErrors(onErr), inactive,
			options.WithDTLSHandshakeTimeout(cfg.DTLSHandshakeTimeout))
	}
	return s, nil
}

// dtlsOptions 返回 DTLS 服务端参数：LwM2M 1.1 §5.2.8 强制的 TLS_PSK_WITH_AES_128_CCM_8 优先，
// 并兼容 Leshan / Californium 默认提供的其他 PSK 套件。
func (s *Server) dtlsOptions() []piondtls.ServerOption {
	opts := []piondtls.ServerOption{
		piondtls.WithPSK(func(identity []byte) ([]byte, error) {
			c, ok := s.cfg.PSK.LookupIdentity(string(identity))
			if !ok {
				return nil, errorx.Unauthenticated(ReasonEndpointMismatch, "未知的 PSK 身份")
			}
			return c.Key, nil
		}),
		// pion 要求服务端设置身份提示；空提示表示不提示（RFC 4279 §2）。
		piondtls.WithPSKIdentityHint([]byte{}),
		piondtls.WithCipherSuites(
			piondtls.TLS_PSK_WITH_AES_128_CCM_8,
			piondtls.TLS_PSK_WITH_AES_128_CCM,
			piondtls.TLS_PSK_WITH_AES_128_GCM_SHA256,
			piondtls.TLS_PSK_WITH_AES_128_CBC_SHA256,
		),
		piondtls.WithExtendedMasterSecret(piondtls.RequestExtendedMasterSecret),
	}
	if s.cfg.DTLSConnectionID {
		opts = append(opts, piondtls.WithConnectionIDGenerator(piondtls.RandomCIDGenerator(8)))
	}
	return opts
}

// UDPAddr 返回 UDP 实际监听地址；未启用时返回 nil。
func (s *Server) UDPAddr() net.Addr {
	if s.udpLn == nil {
		return nil
	}
	return s.udpLn.LocalAddr()
}

// DTLSAddr 返回 DTLS 实际监听地址；未启用时返回 nil。
func (s *Server) DTLSAddr() net.Addr {
	if s.dtlsLn == nil {
		return nil
	}
	return s.dtlsLn.Addr()
}

// HandshakeFailures 返回 DTLS 握手失败的累计次数（例如 PSK 身份未知或密钥不匹配）。
// 计数来自包装后的 pion 连接的 HandshakeContext 返回值（见 handshakeListener），不依赖 go-coap 的错误文案。
func (s *Server) HandshakeFailures() int64 { return s.handshakeFailures.Load() }

func (s *Server) onHandshakeFailure(remote net.Addr, err error) {
	s.handshakeFailures.Add(1)
	s.logger.Warn("dtls 握手失败", slog.String("remote", remote.String()), pkglog.Err(err))
}

// Registry 返回注册表（只读查询使用）。
func (s *Server) Registry() *Registry { return s.registry }

// errServeStopped 表示 Serve 在 ctx 未取消时返回 nil（例如监听被外部关闭）。
var errServeStopped = errors.New("coap 服务在未取消时停止")

// Run 处理请求并周期清理过期注册，直到 ctx 取消或任一监听异常退出；返回前关闭全部监听与连接。
// 任一 Serve 返回（包括 ctx 未取消时返回 nil）都会取消其余协程，Run 不会因此挂住。
func (s *Server) Run(ctx context.Context) error {
	g, gctx := errgroup.WithContext(ctx)
	serve := func(fn func() error) func() error {
		return func() error {
			err := fn()
			if err == nil && gctx.Err() == nil {
				err = errServeStopped
			}
			return err
		}
	}
	if s.udpSrv != nil {
		g.Go(serve(func() error { return s.udpSrv.Serve(s.udpLn) }))
	}
	if s.dtlsSrv != nil {
		ln := &handshakeListener{DTLSListener: s.dtlsLn, onFailure: s.onHandshakeFailure}
		g.Go(serve(func() error { return s.dtlsSrv.Serve(ln) }))
	}
	g.Go(func() error {
		s.sweepLoop(gctx)
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		if s.udpSrv != nil {
			s.udpSrv.Stop()
		}
		if s.dtlsSrv != nil {
			s.dtlsSrv.Stop()
		}
		return nil
	})
	err := g.Wait()
	s.closeListeners()
	s.bg.Wait()
	if err != nil && !errors.Is(err, context.Canceled) {
		return errorx.Internal("LWM2M_SERVE_FAILED", "CoAP 服务异常退出").WithCause(err)
	}
	return nil
}

func (s *Server) closeListeners() {
	if s.udpLn != nil {
		_ = s.udpLn.Close()
	}
	if s.dtlsLn != nil {
		_ = s.dtlsLn.Close()
	}
}

// sweepLoop 按 SweepInterval 清理过期注册。
func (s *Server) sweepLoop(ctx context.Context) {
	t := s.clk.NewTicker(s.cfg.SweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			s.SweepExpired(ctx)
		}
	}
}

// SweepExpired 立即执行一次过期清理，返回被清理的注册。ctx 只作为异步取消观察的父上下文
// （取消信号不传递，各自带超时）。
func (s *Server) SweepExpired(ctx context.Context) []Registration {
	expired := s.registry.Sweep()
	for i := range expired {
		reg := &expired[i]
		s.dropSession(ctx, reg.ID, "注册过期")
		s.logger.Info("lwm2m 注册过期", slog.String("endpoint", reg.Endpoint), slog.String("registration_id", reg.ID))
		s.emit(EventExpired, *reg)
	}
	return expired
}

func (s *Server) emit(t EventType, reg Registration) {
	s.cfg.OnEvent(Event{Type: t, Registration: reg, At: s.clk.Now()})
}

func (s *Server) router() *mux.Router {
	r := mux.NewRouter()
	r.SetErrorHandler(func(err error) { s.logger.Debug("coap 路由错误", pkglog.Err(err)) })
	r.DefaultHandleFunc(func(w mux.ResponseWriter, _ *mux.Message) {
		s.respond(w, codes.NotFound)
	})
	r.HandleFunc("/rd", s.handleRegister)
	r.HandleFunc("/rd/{id}", s.handleRegistration)
	return r
}

func (s *Server) respond(w mux.ResponseWriter, code codes.Code, opts ...message.Option) {
	if err := w.SetResponse(code, message.TextPlain, nil, opts...); err != nil {
		s.logger.Debug("设置 CoAP 响应失败", pkglog.Err(err))
	}
}

// handleRegister 处理 Register：POST /rd?ep=..&lt=..&lwm2m=..&b=..，负载为对象链接。
func (s *Server) handleRegister(w mux.ResponseWriter, r *mux.Message) {
	if r.Code() != codes.POST {
		s.respond(w, codes.MethodNotAllowed)
		return
	}
	q, err := parseQueries(r)
	if err != nil {
		s.respond(w, codes.BadRequest)
		return
	}
	reg := Registration{
		Endpoint:  q["ep"],
		Version:   valueOr(q, "lwm2m", DefaultVersion),
		Binding:   valueOr(q, "b", DefaultBinding),
		SMSNumber: q["sms"],
		Lifetime:  DefaultLifetime,
		Addr:      w.Conn().RemoteAddr().String(),
	}
	_, reg.QueueMode = q["Q"]
	if lt, ok := q["lt"]; ok {
		d, err := parseLifetime(lt)
		if err != nil {
			s.respond(w, codes.BadRequest)
			return
		}
		reg.Lifetime = d
	}
	reg.Objects, reg.ObjectVersions, err = readObjectLinks(r)
	if err != nil {
		s.respond(w, codes.BadRequest)
		return
	}
	identity, secure := pskIdentity(w.Conn())
	if code, ok := s.authorize(reg.Endpoint, identity, secure); !ok {
		s.logger.Warn("lwm2m 注册被拒绝", slog.String("endpoint", reg.Endpoint), slog.Bool("secure", secure))
		s.respond(w, code)
		s.emit(EventRejected, Registration{Endpoint: reg.Endpoint, Addr: reg.Addr})
		return
	}
	reg.PSKIdentity = identity
	created, replaced, err := s.registry.Register(reg)
	if err != nil {
		s.respond(w, codes.BadRequest)
		return
	}
	if replaced != nil {
		s.dropSession(r.Context(), replaced.ID, "同一 endpoint 重新注册")
		s.emit(EventReplaced, *replaced)
	}
	s.setSession(r.Context(), created.ID, w.Conn())
	s.warnLifetime(created)
	s.logger.Info("lwm2m 注册", slog.String("endpoint", created.Endpoint), slog.String("registration_id", created.ID),
		slog.Duration("lifetime", created.Lifetime), slog.Bool("secure", secure))
	s.respond(w, codes.Created,
		message.Option{ID: message.LocationPath, Value: []byte("rd")},
		message.Option{ID: message.LocationPath, Value: []byte(created.ID)})
	s.emit(EventRegistered, created)
}

// authorize 校验安全绑定：DTLS 连接的 PSK 身份必须绑定到该 endpoint；配置了 PSK 的 endpoint 不允许走非安全通道。
func (s *Server) authorize(endpoint, identity string, secure bool) (codes.Code, bool) {
	if endpoint == "" {
		return codes.BadRequest, false
	}
	if s.cfg.PSK == nil {
		return codes.Empty, true
	}
	if secure {
		c, ok := s.cfg.PSK.LookupIdentity(identity)
		if !ok || c.Endpoint != endpoint {
			return codes.Forbidden, false
		}
		return codes.Empty, true
	}
	if s.cfg.PSK.EndpointHasPSK(endpoint) {
		return codes.Forbidden, false
	}
	return codes.Empty, true
}

// handleRegistration 处理 Update（POST /rd/{id}）与 Deregister（DELETE /rd/{id}）。
func (s *Server) handleRegistration(w mux.ResponseWriter, r *mux.Message) {
	id := r.RouteParams.Vars["id"]
	reg, ok := s.registry.Get(id)
	if !ok {
		s.respond(w, codes.NotFound)
		return
	}
	// 更新与注销必须来自建立注册时的同一安全身份，防止他人篡改注册。
	identity, _ := pskIdentity(w.Conn())
	if identity != reg.PSKIdentity {
		s.respond(w, codes.Forbidden)
		return
	}
	switch r.Code() {
	case codes.POST:
		s.handleUpdate(w, r, id)
	case codes.DELETE:
		dereg, err := s.registry.Deregister(id)
		if err != nil {
			s.respond(w, codes.NotFound)
			return
		}
		s.dropSession(r.Context(), id, "注销")
		s.logger.Info("lwm2m 注销", slog.String("endpoint", dereg.Endpoint), slog.String("registration_id", id))
		s.respond(w, codes.Deleted)
		s.emit(EventDeregistered, dereg)
	default:
		s.respond(w, codes.MethodNotAllowed)
	}
}

func (s *Server) handleUpdate(w mux.ResponseWriter, r *mux.Message, id string) {
	q, err := parseQueries(r)
	if err != nil {
		s.respond(w, codes.BadRequest)
		return
	}
	p := UpdateParams{Addr: w.Conn().RemoteAddr().String()}
	if lt, ok := q["lt"]; ok {
		d, err := parseLifetime(lt)
		if err != nil {
			s.respond(w, codes.BadRequest)
			return
		}
		p.Lifetime = &d
	}
	if b, ok := q["b"]; ok {
		p.Binding = &b
	}
	if sms, ok := q["sms"]; ok {
		p.SMSNumber = &sms
	}
	p.Objects, p.ObjectVersions, err = readObjectLinks(r)
	if err != nil {
		s.respond(w, codes.BadRequest)
		return
	}
	updated, err := s.registry.Update(id, p)
	if err != nil {
		s.respond(w, codes.NotFound)
		return
	}
	// 客户端地址可能因 NAT 重绑定或重新握手而变化，下行改用最新连接。
	s.setSession(r.Context(), id, w.Conn())
	s.warnLifetime(updated)
	s.respond(w, codes.Changed)
	s.emit(EventUpdated, updated)
}

// warnLifetime 在注册的 lifetime + 宽限期超过连接不活跃超时时记录告警：此时连接可能先于注册过期被回收，
// UDP 下行需要重建连接（原连接上的观察失效），DTLS 下行在设备重新握手前不可达。
func (s *Server) warnLifetime(reg Registration) {
	if reg.Lifetime+s.cfg.ExpiryGrace > s.cfg.InactivityTimeout {
		s.logger.Warn("lwm2m 注册 lifetime 超过连接不活跃超时", slog.String("endpoint", reg.Endpoint),
			slog.String("registration_id", reg.ID), slog.Duration("lifetime", reg.Lifetime),
			slog.Duration("inactivity_timeout", s.cfg.InactivityTimeout))
	}
}

// setSession 记录注册的下行连接。连接变化（例如 UDP 源地址变化或重新握手）时，旧连接上的观察已无法收到通知，
// 一并失效并异步向旧连接发送取消。
func (s *Server) setSession(ctx context.Context, id string, conn mux.Conn) {
	s.mu.Lock()
	stale := s.takeObservationsLocked(id, func(o *Observation) bool { return o.conn != conn })
	s.sessions[id] = &session{conn: conn, addr: conn.RemoteAddr()}
	s.mu.Unlock()
	s.endObservations(ctx, id, stale, "下行连接变化")
}

// dropSession 删除注册的会话，并结束该注册上的全部观察（向设备异步发送取消，失败忽略）。
func (s *Server) dropSession(ctx context.Context, id, reason string) {
	s.mu.Lock()
	delete(s.sessions, id)
	obs := s.takeObservationsLocked(id, func(*Observation) bool { return true })
	s.mu.Unlock()
	s.endObservations(ctx, id, obs, reason)
}

// takeObservationsLocked 从注册上摘下满足 match 的观察并返回；调用方必须持有 s.mu。
func (s *Server) takeObservationsLocked(regID string, match func(*Observation) bool) map[*Observation]struct{} {
	set := s.observations[regID]
	var taken map[*Observation]struct{}
	for o := range set {
		if !match(o) {
			continue
		}
		if taken == nil {
			taken = map[*Observation]struct{}{}
		}
		taken[o] = struct{}{}
		delete(set, o)
	}
	if len(set) == 0 {
		delete(s.observations, regID)
	}
	return taken
}

// trackObservation 把观察登记到注册上；注册的会话已不存在或下行连接已变化时返回 false。
func (s *Server) trackObservation(o *Observation) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[o.regID]
	if sess == nil || sess.conn != o.conn {
		return false
	}
	set := s.observations[o.regID]
	if set == nil {
		set = map[*Observation]struct{}{}
		s.observations[o.regID] = set
	}
	set[o] = struct{}{}
	return true
}

func (s *Server) untrackObservation(o *Observation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if set := s.observations[o.regID]; set != nil {
		delete(set, o)
		if len(set) == 0 {
			delete(s.observations, o.regID)
		}
	}
}

// endObservationsLocal 在本地结束一组观察（之后到达的通知被丢弃，Done 通道关闭）并记录日志，不向设备发送取消。
func (s *Server) endObservationsLocal(regID string, obs map[*Observation]struct{}, reason string) {
	if len(obs) == 0 {
		return
	}
	s.logger.Warn("lwm2m 观察已失效，需要重新建立", slog.String("registration_id", regID),
		slog.String("reason", reason), slog.Int("count", len(obs)))
	for o := range obs {
		o.end()
	}
}

// endObservations 在本地结束一组观察后，异步向设备发送取消（连接已关闭时会快速失败）。
// 取消请求的上下文继承 ctx 的值但不继承其取消（请求处理结束不应打断取消），各自带超时，Run 返回前等待。
func (s *Server) endObservations(ctx context.Context, regID string, obs map[*Observation]struct{}, reason string) {
	s.endObservationsLocal(regID, obs, reason)
	base := context.WithoutCancel(ctx)
	for o := range obs {
		s.bg.Go(func() {
			ctx, cancel := context.WithTimeout(base, observeCancelTimeout)
			defer cancel()
			if err := o.cancelRemote(ctx); err != nil {
				s.logger.Debug("取消失效观察失败", slog.String("registration_id", regID), pkglog.Err(err))
			}
		})
	}
}

// pskIdentity 从连接中取出 DTLS-PSK 身份；非 DTLS 连接返回 secure=false。
func pskIdentity(conn mux.Conn) (identity string, secure bool) {
	dc, ok := conn.NetConn().(connectionStater)
	if !ok {
		return "", false
	}
	st, ok := dc.ConnectionState()
	if !ok {
		return "", true
	}
	return string(st.IdentityHint), true
}

// parseQueries 解析 Uri-Query 为键值表；无值的参数（如 Q）对应空串。
func parseQueries(r *mux.Message) (map[string]string, error) {
	qs, err := r.Queries()
	if err != nil && !errors.Is(err, message.ErrOptionNotFound) {
		return nil, err
	}
	out := make(map[string]string, len(qs))
	for _, q := range qs {
		k, v, _ := strings.Cut(q, "=")
		out[k] = v
	}
	return out, nil
}

func valueOr(q map[string]string, key, def string) string {
	if v, ok := q[key]; ok && v != "" {
		return v
	}
	return def
}

func parseLifetime(s string) (time.Duration, error) {
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil || n == 0 {
		return 0, errorx.InvalidArgument(ReasonInvalidRegistration, "lifetime 无效")
	}
	return time.Duration(n) * time.Second, nil
}

// readObjectLinks 读取并解析注册 / 更新负载中的对象链接；负载为空时返回 nil（更新时表示不变）。
func readObjectLinks(r *mux.Message) ([]Path, map[uint16]string, error) {
	if r.Body() == nil {
		return nil, nil, nil
	}
	body, err := r.ReadBody()
	if err != nil {
		return nil, nil, errorx.InvalidArgument(ReasonInvalidPayload, "读取负载失败").WithCause(err)
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, nil, nil
	}
	links, err := ParseLinkFormat(string(body))
	if err != nil {
		return nil, nil, err
	}
	versions := map[uint16]string{}
	for _, l := range links {
		p, err := ParsePath(l.Target)
		if err == nil && p.Depth() == 1 {
			if v, ok := l.Params["ver"]; ok {
				versions[p.ObjectID()] = v
			}
		}
	}
	return ObjectLinks(links), versions, nil
}
