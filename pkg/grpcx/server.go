// Package grpcx 提供平台统一的 gRPC 服务端与客户端（详见 docs/standards/api-design.md、error-codes.md）。
//
// 服务端拦截器链（按执行顺序）：
//
//	recovery → metrics → 访问日志 → 错误映射 → 认证鉴权（方法 option）→ protovalidate → handler
//
// 认证鉴权遵循「安全默认」：方法必须声明 (iot.common.v1.auth)，未声明的方法一律拒绝；
// allow_anonymous 方法无需凭据；其余方法需携带入口签发的内部主体令牌（metadata x-iot-principal），
// 并由 Authorizer 判定是否具备所声明的权限码。
package grpcx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"time"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/health"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// ServerConfig 是 gRPC 服务端配置。
type ServerConfig struct {
	// Addr 为监听地址，默认 :9000。
	Addr string `koanf:"addr"`
	// MaxRecvMsgSize / MaxSendMsgSize 为单条消息大小上限（字节），默认 4 MiB / 16 MiB。
	MaxRecvMsgSize int `koanf:"max_recv_msg_size"`
	MaxSendMsgSize int `koanf:"max_send_msg_size"`
	// MaxConnectionAge 促使客户端定期重连并重新解析 DNS，使 headless Service 下的负载重新均衡，默认 5m。
	MaxConnectionAge time.Duration `koanf:"max_connection_age"`
	// MaxConnectionAgeGrace 为连接到期后的宽限时间，默认 30s。
	MaxConnectionAgeGrace time.Duration `koanf:"max_connection_age_grace"`
	// KeepaliveTime 为服务端 keepalive 探测间隔，默认 30s。
	KeepaliveTime time.Duration `koanf:"keepalive_time"`
	// GracefulTimeout 为优雅停止的最长等待时间，超时后强制停止，默认 15s。
	GracefulTimeout time.Duration `koanf:"graceful_timeout"`
	// Reflection 为 true 时注册 gRPC 反射服务（仅建议开发环境开启）。
	Reflection bool `koanf:"reflection"`
}

// DefaultServerConfig 返回默认服务端配置。
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Addr:                  ":9000",
		MaxRecvMsgSize:        4 << 20,
		MaxSendMsgSize:        16 << 20,
		MaxConnectionAge:      5 * time.Minute,
		MaxConnectionAgeGrace: 30 * time.Second,
		KeepaliveTime:         30 * time.Second,
		GracefulTimeout:       15 * time.Second,
	}
}

// TokenVerifier 校验内部主体令牌（由 pkg/authn 实现）。
type TokenVerifier interface {
	VerifyPrincipalToken(ctx context.Context, token string) (*principal.Principal, error)
}

// Authorizer 判定主体是否具备权限码（由 iam 客户端实现）；返回 nil 表示允许。
type Authorizer interface {
	Authorize(ctx context.Context, p *principal.Principal, permission string) error
}

// ServerDeps 是服务端依赖。
type ServerDeps struct {
	Logger   *slog.Logger
	Registry prometheus.Registerer
	Health   *health.Registry
	Verifier TokenVerifier
	// Authorizer 为 nil 时，声明了权限码的方法一律拒绝（安全默认）。
	Authorizer Authorizer
	// Catalog 为错误消息多语言目录，可为 nil。
	Catalog *errorx.Catalog
	// Domain 为 google.rpc.ErrorInfo.domain，通常为 <服务名>.iot。
	Domain string
	// PublicMethods 为无需声明 AuthRule 也允许匿名访问的方法（health 与反射服务已内置）。
	PublicMethods []string
	// TrustedClientInfoIssuers 为可信的客户端信息来源（内部令牌 kid 策略登记的签发方服务名）：
	// 只有这些签发方的令牌伴随的 x-iot-client-ip / x-iot-user-agent 被采信（SEC-67）。
	// 为 nil 时取 DefaultTrustedClientInfoIssuers；校验方未配置 kid 策略时任何来源都不可信。
	TrustedClientInfoIssuers []string
}

// builtinPublic 是内置的匿名方法：健康检查与反射。
var builtinPublic = []string{
	"/grpc.health.v1.Health/Check",
	"/grpc.health.v1.Health/Watch",
	"/grpc.health.v1.Health/List",
	"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
	"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
}

// Server 是由 app.App 管理生命周期的 gRPC 服务端组件。
type Server struct {
	cfg     ServerConfig
	deps    ServerDeps
	srv     *grpc.Server
	metrics *grpcprom.ServerMetrics
	rules   ruleCache
	public  map[string]bool

	mu sync.Mutex
	ln net.Listener
}

// NewServer 创建 gRPC 服务端，业务服务通过 GRPC() 注册实现后交给 app 运行。
func NewServer(cfg ServerConfig, deps ServerDeps, opts ...grpc.ServerOption) (*Server, error) {
	if deps.Logger == nil {
		return nil, errors.New("grpcx: ServerDeps.Logger 不能为空")
	}
	if deps.TrustedClientInfoIssuers == nil {
		deps.TrustedClientInfoIssuers = DefaultTrustedClientInfoIssuers
	}
	s := &Server{cfg: cfg, deps: deps, public: map[string]bool{}}
	for _, m := range append(append([]string(nil), builtinPublic...), deps.PublicMethods...) {
		s.public[m] = true
	}
	s.metrics = grpcprom.NewServerMetrics(grpcprom.WithServerHandlingTimeHistogram(
		grpcprom.WithHistogramBuckets(metrics.DurationBuckets)))
	if deps.Registry != nil {
		if err := deps.Registry.Register(s.metrics); err != nil {
			return nil, fmt.Errorf("grpcx: 注册指标: %w", err)
		}
	}
	base := make([]grpc.ServerOption, 0, 8+len(opts))
	base = append(base,
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgSize),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      cfg.MaxConnectionAge,
			MaxConnectionAgeGrace: cfg.MaxConnectionAgeGrace,
			Time:                  cfg.KeepaliveTime,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(
			recovery.UnaryServerInterceptor(recovery.WithRecoveryHandlerContext(s.onPanic)),
			s.metrics.UnaryServerInterceptor(grpcprom.WithExemplarFromContext(metrics.ExemplarLabels)),
			s.unaryAccessLog,
			s.unaryErrorMapping,
			s.unaryAuth,
			newValidator().unary,
		),
		grpc.ChainStreamInterceptor(
			recovery.StreamServerInterceptor(recovery.WithRecoveryHandlerContext(s.onPanic)),
			s.metrics.StreamServerInterceptor(grpcprom.WithExemplarFromContext(metrics.ExemplarLabels)),
			s.streamErrorMapping,
			s.streamAuth,
		),
	)
	s.srv = grpc.NewServer(append(base, opts...)...)
	if deps.Health != nil {
		grpc_health_v1.RegisterHealthServer(s.srv, &healthServer{reg: deps.Health})
	}
	if cfg.Reflection {
		reflection.Register(s.srv)
	}
	return s, nil
}

// GRPC 返回底层 *grpc.Server，用于注册服务实现。
func (s *Server) GRPC() *grpc.Server { return s.srv }

// Name 实现 app.Component。
func (s *Server) Name() string { return "grpc" }

// Addr 返回实际监听地址（启动后有效）。
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Run 实现 app.Component：监听并服务，ctx 取消后优雅停止。
func (s *Server) Run(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("grpcx: 监听 %s: %w", s.cfg.Addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve 在给定 listener 上服务（测试可传入 bufconn），ctx 取消后优雅停止。
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	s.metrics.InitializeMetrics(s.srv)
	errCh := make(chan error, 1)
	go func() { errCh <- s.srv.Serve(ln) }()
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("grpcx: 服务异常退出: %w", err)
		}
		return nil
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() {
		s.srv.GracefulStop()
		close(stopped)
	}()
	t := time.NewTimer(s.cfg.GracefulTimeout)
	defer t.Stop()
	select {
	case <-stopped:
	case <-t.C:
		s.deps.Logger.Warn("gRPC 优雅停止超时，强制停止", "timeout", s.cfg.GracefulTimeout.String())
		s.srv.Stop()
	}
	return nil
}

// onPanic 记录 panic 现场并返回已映射的 INTERNAL status（recovery 位于拦截器最外层，不经过错误映射）。
func (s *Server) onPanic(ctx context.Context, p any) error {
	s.deps.Logger.ErrorContext(ctx, "gRPC 处理发生 panic", "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
	return ToStatus(errorx.Internal(errorx.ReasonInternal, "服务内部错误"), s.deps.Domain, s.deps.Catalog,
		Languages(ctx)).Err()
}
