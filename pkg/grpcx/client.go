package grpcx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"

	"github.com/linxin2429/Starling/pkg/principal"
)

// ClientConfig 是 gRPC 客户端配置。
type ClientConfig struct {
	// Target 为目标地址，K8s 中使用 headless Service：dns:///device.iot-system.svc.cluster.local:9000。
	Target string `koanf:"target"`
	// Timeout 为未设置 deadline 时的默认调用超时，默认 5s。
	Timeout time.Duration `koanf:"timeout"`
	// MaxAttempts 为 UNAVAILABLE 时的最大尝试次数（含首次），默认 3；仅适用于幂等或带幂等键的调用。
	MaxAttempts int `koanf:"max_attempts"`
	// KeepaliveTime 为客户端 keepalive 探测间隔，默认 30s。
	KeepaliveTime time.Duration `koanf:"keepalive_time"`
	// TLS 为传输层安全配置；未启用时使用明文（集群内由服务网格提供 mTLS）。
	TLS TLSConfig `koanf:"tls"`
}

// TLSConfig 是客户端 TLS 配置。
type TLSConfig struct {
	Enabled    bool   `koanf:"enabled"`
	CAFile     string `koanf:"ca_file" secret:"ca"`
	CertFile   string `koanf:"cert_file"`
	KeyFile    string `koanf:"key_file" secret:"file"`
	ServerName string `koanf:"server_name"`
}

// DefaultClientConfig 返回默认客户端配置。
func DefaultClientConfig(target string) ClientConfig {
	return ClientConfig{Target: target, Timeout: 5 * time.Second, MaxAttempts: 3, KeepaliveTime: 30 * time.Second}
}

// TokenSource 提供服务身份令牌，用于后台任务等没有上游主体的调用（由 pkg/authn 实现）。
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// Dial 创建 gRPC 客户端连接（非阻塞）：round_robin 负载均衡、UNAVAILABLE 重试、默认超时、
// OTel 追踪、主体令牌透传，并把返回的 status 还原为 errorx 错误。
func Dial(cfg ClientConfig, tokens TokenSource, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if cfg.Target == "" {
		return nil, errors.New("grpcx: 客户端 target 不能为空")
	}
	creds, err := transportCredentials(cfg.TLS)
	if err != nil {
		return nil, err
	}
	base := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultServiceConfig(serviceConfig(cfg.MaxAttempts)),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: cfg.KeepaliveTime, PermitWithoutStream: true}),
		grpc.WithChainUnaryInterceptor(
			timeoutInterceptor(cfg.Timeout),
			propagationInterceptor(tokens),
			errorConversionInterceptor,
		),
		grpc.WithChainStreamInterceptor(streamPropagationInterceptor(tokens)),
	}
	conn, err := grpc.NewClient(cfg.Target, append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("grpcx: 创建客户端 %s: %w", cfg.Target, err)
	}
	return conn, nil
}

// serviceConfig 生成 round_robin 负载均衡配置；maxAttempts ≥ 2 时附加 UNAVAILABLE 重试策略。
func serviceConfig(maxAttempts int) string {
	if maxAttempts < 2 {
		return `{"loadBalancingConfig": [{"round_robin": {}}]}`
	}
	return fmt.Sprintf(`{
  "loadBalancingConfig": [{"round_robin": {}}],
  "methodConfig": [{
    "name": [{}],
    "retryPolicy": {
      "maxAttempts": %d,
      "initialBackoff": "0.1s",
      "maxBackoff": "1s",
      "backoffMultiplier": 2,
      "retryableStatusCodes": ["UNAVAILABLE"]
    }
  }]
}`, maxAttempts)
}

func transportCredentials(cfg TLSConfig) (credentials.TransportCredentials, error) {
	if !cfg.Enabled {
		return insecure.NewCredentials(), nil
	}
	tc := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(filepath.Clean(cfg.CAFile))
		if err != nil {
			return nil, fmt.Errorf("grpcx: 读取 CA 证书: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("grpcx: CA 证书格式非法")
		}
		tc.RootCAs = pool
	}
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("grpcx: 加载客户端证书: %w", err)
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	return credentials.NewTLS(tc), nil
}

// timeoutInterceptor 为未设置 deadline 的调用加上默认超时。
func timeoutInterceptor(d time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		if _, ok := ctx.Deadline(); !ok && d > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d)
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// outgoing 构造出站 metadata：优先透传上游主体令牌，否则使用服务身份令牌；同时透传请求 ID、语言与可信的客户端信息。
func outgoing(ctx context.Context, tokens TokenSource) (context.Context, error) {
	pairs := make([]string, 0, 6)
	if t, ok := principal.Token(ctx); ok {
		pairs = append(pairs, HeaderPrincipal, t)
	} else if tokens != nil {
		t, err := tokens.Token(ctx)
		if err != nil {
			return ctx, fmt.Errorf("grpcx: 获取服务身份令牌: %w", err)
		}
		pairs = append(pairs, HeaderPrincipal, t)
	}
	if rid := RequestID(ctx); rid != "" {
		pairs = append(pairs, HeaderRequestID, rid)
	}
	pairs = append(pairs, outgoingClientInfo(ctx)...)
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if lang := firstValue(md, HeaderAcceptLanguage, gatewayPrefix+HeaderAcceptLanguage); lang != "" {
			pairs = append(pairs, HeaderAcceptLanguage, lang)
		}
	}
	if len(pairs) == 0 {
		return ctx, nil
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...), nil
}

func propagationInterceptor(tokens TokenSource) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		ctx, err := outgoing(ctx, tokens)
		if err != nil {
			return err
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func streamPropagationInterceptor(tokens TokenSource) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		ctx, err := outgoing(ctx, tokens)
		if err != nil {
			return nil, err
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

// errorConversionInterceptor 把下游返回的 gRPC status 还原为 errorx 错误，便于业务代码用 errors.Is 判断。
func errorConversionInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
) error {
	if err := invoker(ctx, method, req, reply, cc, opts...); err != nil {
		return FromError(err)
	}
	return nil
}
