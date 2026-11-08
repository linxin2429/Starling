// Package obsdemo 是 P0 验收用的可观测性示例服务（改动记录 0019）：用 pkg/app + pkg/grpcx + pkg/httpx
// 实现 iot.testing.v1.EchoService，经 grpc-gateway 暴露 REST，接入 pkg/otelx（追踪）、pkg/metrics（带 exemplar 的指标）
// 与 pkg/log（带 trace_id 的 slog JSON），用于验证指标 exemplar → Tempo 追踪 → Loki 日志在 Grafana 中的关联跳转
// （OBS-50，make verify-obs）。
//
// 一次 REST 请求的链路：HTTP 中间件（RequestID → Tracing → Metrics → AccessLog → Recover → 演示认证）
// → grpc-gateway → 回环 gRPC 连接（grpcx.Dial，透传主体令牌）→ grpcx 服务端拦截器链（指标、日志、错误映射、
// 方法注解鉴权、protovalidate）→ Echo 实现（业务子 span、业务指标、业务日志）。
//
// 演示认证模拟 apigw 的职责：请求携带 Authorization: Bearer <demo.api_token> 时，HTTP 层用进程内临时生成的
// Ed25519 密钥经 pkg/authn 签发内部主体令牌，服务端以 authn.PrincipalTokenVerifier + authz.Authorizer 鉴权。
// 本服务只用于演示与验收，不得承载业务。
package obsdemo

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/httpx"
)

// Name 是服务名（日志、指标、追踪中的 service 字段）。
const Name = "obsdemo"

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_OBSDEMO_"

// Config 是示例服务的配置。
type Config struct {
	// App 为进程级配置（日志、追踪、管理端口、优雅退出）。
	App app.Config `koanf:"app"`
	// GRPC 为 gRPC 服务端配置，默认 :9000。
	GRPC grpcx.ServerConfig `koanf:"grpc"`
	// HTTP 为 REST（grpc-gateway）服务端配置，默认 :8080。
	HTTP httpx.ServerConfig `koanf:"http"`
	// Demo 为演示认证配置。
	Demo DemoConfig `koanf:"demo"`
}

// DemoConfig 是演示认证配置。
type DemoConfig struct {
	// APIToken 为 REST 调用 Echo 时使用的 Bearer 令牌；为空时不接受任何令牌（Echo 一律返回未认证）。
	// 口令经 IOT_OBSDEMO_DEMO__API_TOKEN_FILE 从 secret 文件注入（CFG-30）。
	APIToken string `koanf:"api_token" secret:"optional"`
	// TenantID 为令牌对应主体所属的租户。
	TenantID string `koanf:"tenant_id"`
	// UserID 为令牌对应的用户主体 ID。
	UserID string `koanf:"user_id"`
	// TokenTTL 为签发的内部主体令牌有效期，默认 60s。
	TokenTTL time.Duration `koanf:"token_ttl"`
}

// reasonPattern 是错误原因（reason）的合法格式：大写字母开头的 UPPER_SNAKE_CASE（error-codes.md）。
var reasonPattern = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,62}[A-Z0-9]$`)

// DefaultConfig 返回默认配置：开发环境、追踪按 100% 采样（管理面流量，observability.md §3.3）。
func DefaultConfig() Config {
	c := Config{
		App:  app.DefaultConfig(Name),
		GRPC: grpcx.DefaultServerConfig(),
		HTTP: httpx.DefaultServerConfig(),
		Demo: DemoConfig{
			TenantID: "0190f3c2-0000-7000-8000-00000000d3e0",
			UserID:   "obsdemo-user",
			TokenTTL: time.Minute,
		},
	}
	c.App.Telemetry.SampleRatio = 1
	return c
}

// IsProd 实现 conf.Environment：生产环境下 conf.Load 拒绝弱口令（SEC-05）。
func (c Config) IsProd() bool { return c.App.IsProd() }

// Validate 实现 conf.Validator。
func (c Config) Validate() error {
	var errs []error
	if err := c.App.Validate(); err != nil {
		errs = append(errs, err)
	}
	if c.GRPC.Addr == "" || c.HTTP.Addr == "" {
		errs = append(errs, errors.New("grpc.addr 与 http.addr 不能为空"))
	}
	if c.Demo.TenantID == "" || c.Demo.UserID == "" {
		errs = append(errs, errors.New("demo.tenant_id 与 demo.user_id 不能为空"))
	}
	if c.Demo.TokenTTL <= 0 {
		errs = append(errs, fmt.Errorf("demo.token_ttl 必须为正数，实际为 %s", c.Demo.TokenTTL))
	}
	return errors.Join(errs...)
}

// LoadConfig 按「默认值 → YAML（可选）→ IOT_OBSDEMO_ 环境变量 → *_FILE」加载配置。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	cfg := DefaultConfig()
	all := append([]conf.Option{conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix)}, opts...)
	if err := conf.Load(&cfg, all...); err != nil {
		return Config{}, fmt.Errorf("obsdemo: 加载配置: %w", err)
	}
	return cfg, nil
}
