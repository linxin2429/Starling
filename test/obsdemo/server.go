package obsdemo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	testingv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/testing/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/httpx"
)

// maxBodyBytes 是 REST 请求体上限。
const maxBodyBytes = 1 << 20

// Server 是装配完成、尚未运行的示例服务。
type Server struct {
	app    *app.App
	grpcLn net.Listener
	httpLn net.Listener
}

// Serve 加载配置并运行示例服务，阻塞直到收到退出信号（cli.Spec.Serve）。
func Serve(ctx context.Context, configFile string) error {
	cfg, err := LoadConfig(configFile)
	if err != nil {
		return err
	}
	s, err := New(ctx, cfg)
	if err != nil {
		return err
	}
	return s.Run(ctx)
}

// New 装配示例服务：先监听 gRPC 与 HTTP 端口（端口冲突时立即失败，且回环连接能拿到实际地址），
// 再创建 gRPC 服务端、回环客户端、grpc-gateway 与 HTTP 中间件链。opts 透传给 app.New。
// 装配失败时关闭已监听的端口，并调用 app.Close 释放 app.New 创建的资源与已登记的清理（L-10）。
func New(ctx context.Context, cfg Config, opts ...app.Option) (_ *Server, err error) {
	a, err := app.New(ctx, cfg.App, opts...)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	s := &Server{app: a}
	defer func() {
		if err != nil {
			s.closeListeners()
			// 装配错误才是要返回的结果，释放失败只追加在其后。
			if cerr := a.Close(context.WithoutCancel(ctx)); cerr != nil {
				err = errors.Join(err, cerr)
			}
		}
	}()
	if s.grpcLn, err = lc.Listen(ctx, "tcp", cfg.GRPC.Addr); err != nil {
		return nil, fmt.Errorf("obsdemo: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	if s.httpLn, err = lc.Listen(ctx, "tcp", cfg.HTTP.Addr); err != nil {
		return nil, fmt.Errorf("obsdemo: 监听 HTTP %s: %w", cfg.HTTP.Addr, err)
	}
	ew := httpx.ErrorWriter{Domain: Name + ".iot"}
	auth, err := newDemoAuth(cfg.Demo, a.Clock(), a.Metrics(), ew)
	if err != nil {
		return nil, err
	}
	gs, err := newGRPCServer(cfg, a, auth)
	if err != nil {
		return nil, err
	}
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig(loopbackTarget(s.grpcLn.Addr())), nil)
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 创建回环 gRPC 连接: %w", err)
	}
	// 创建后立即登记：之后的装配失败由 a.Close 关闭，正常运行时由 Run 退出时关闭。
	a.OnStop("grpc-loopback", func(context.Context) error { return conn.Close() })
	handler, err := newHTTPHandler(ctx, a, conn, auth, ew)
	if err != nil {
		return nil, err
	}
	hs := httpx.NewServer("api", cfg.HTTP, handler, a.Logger())
	grpcLn, httpLn := s.grpcLn, s.httpLn
	a.Add(
		app.ComponentFunc("grpc", func(ctx context.Context) error { return gs.Serve(ctx, grpcLn) }),
		app.ComponentFunc("http-api", func(ctx context.Context) error { return hs.Serve(ctx, httpLn) }),
	)
	return s, nil
}

// Run 运行示例服务，阻塞直到收到退出信号、ctx 被取消或某个组件异常。
func (s *Server) Run(ctx context.Context) error { return s.app.Run(ctx) }

// GRPCAddr 返回 gRPC 实际监听地址。
func (s *Server) GRPCAddr() string { return s.grpcLn.Addr().String() }

// HTTPAddr 返回 REST 实际监听地址。
func (s *Server) HTTPAddr() string { return s.httpLn.Addr().String() }

// AdminAddr 返回管理端口实际监听地址（Run 启动后有效）。
func (s *Server) AdminAddr() string { return s.app.AdminAddr() }

func (s *Server) closeListeners() {
	for _, ln := range []net.Listener{s.grpcLn, s.httpLn} {
		if ln != nil {
			_ = ln.Close()
		}
	}
}

// newGRPCServer 创建带平台标准拦截器链的 gRPC 服务端并注册 EchoService。
func newGRPCServer(cfg Config, a *app.App, auth *demoAuth) (*grpcx.Server, error) {
	gs, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger:     a.Logger(),
		Registry:   a.Metrics(),
		Health:     a.Health(),
		Verifier:   auth.verifier,
		Authorizer: auth.authz,
		Domain:     Name + ".iot",
	})
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 创建 gRPC 服务端: %w", err)
	}
	em, err := newEchoMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	testingv1.RegisterEchoServiceServer(gs.GRPC(), &echoServer{
		logger:  a.Logger(),
		tracer:  otel.Tracer("github.com/dengxinlin/iot-platform/test/obsdemo"),
		clock:   a.Clock(),
		metrics: em,
	})
	return gs, nil
}

// newHTTPHandler 创建 REST 入口：grpc-gateway 经回环 gRPC 连接转发，外层为平台标准中间件链。
// 顺序 RequestID → Tracing → Metrics → AccessLog 保证 HTTP 指标带 exemplar、访问日志带 trace_id。
func newHTTPHandler(ctx context.Context, a *app.App, conn *grpc.ClientConn, auth *demoAuth,
	ew httpx.ErrorWriter,
) (http.Handler, error) {
	mux := runtime.NewServeMux(httpx.GatewayOptions(ew)...)
	if err := testingv1.RegisterEchoServiceHandler(ctx, mux, conn); err != nil {
		return nil, fmt.Errorf("obsdemo: 注册 REST 网关: %w", err)
	}
	metricsMW, err := httpx.Metrics(a.Metrics(), "api")
	if err != nil {
		return nil, err
	}
	return httpx.Chain(mux,
		httpx.RequestID(),
		httpx.Tracing(Name),
		metricsMW,
		httpx.AccessLog(a.Logger(), slog.LevelInfo),
		httpx.Recover(a.Logger(), ew),
		httpx.SecurityHeaders(),
		httpx.BodyLimit(maxBodyBytes),
		auth.middleware,
	), nil
}

// loopbackTarget 把监听地址转换为回环拨号地址：监听在通配地址（0.0.0.0、::）时改用 127.0.0.1。
func loopbackTarget(addr net.Addr) string {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return addr.String()
	}
	host := tcp.IP.String()
	if tcp.IP == nil || tcp.IP.IsUnspecified() {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, fmt.Sprint(tcp.Port))
}
