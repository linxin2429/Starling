// Package healthcheck 探测一组服务的 /readyz 与基础依赖的连通性，供部署后验收、升级前检查与 k8s Job 使用。
//
// 依赖探测复用 pkg 中各客户端的就绪检查（pkg/db、pkg/cache、pkg/mq、pkg/tdx 的 Checker），
// 与服务自身的 /readyz 判定一致；全部检查经 pkg/health 的 Registry 并行执行，每项有独立超时。
// 探测目标是平台自己的基础设施地址（来自运维配置而非租户输入），因此不经过 pkg/egress。
package healthcheck

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// applicationName 是 iotctl 连接依赖时上报的客户端名称。
const applicationName = "iotctl"

// HTTPTarget 是一个 HTTP 探测目标：响应 2xx 视为健康。
type HTTPTarget struct {
	// Name 为检查项名称。
	Name string `koanf:"name"`
	// URL 为探测地址，服务通常为管理端口的 /readyz，如 http://device:9090/readyz。
	URL string `koanf:"url" secret:"dsn"`
}

// PostgresTarget 是一个 PostgreSQL 探测目标。
type PostgresTarget struct {
	// Name 为检查项名称，通常为库名。
	Name string `koanf:"name"`
	// DSN 为连接串；口令建议经 Password 字段的 *_FILE 注入。
	DSN string `koanf:"dsn" secret:"dsn"`
	// Password 为口令（可选，覆盖 DSN 中的口令）。
	Password string `koanf:"password" secret:"optional"`
}

// ValkeyTarget 是一个 Valkey 探测目标。
type ValkeyTarget struct {
	// Name 为检查项名称。
	Name string `koanf:"name"`
	// Addrs 为地址列表（host:port）。
	Addrs []string `koanf:"addrs"`
	// Username 为 ACL 用户名，为空表示 default 用户。
	Username string `koanf:"username"`
	// Password 为口令。
	Password string `koanf:"password" secret:"optional"`
}

// NATSTarget 是一个 NATS 探测目标（同时检查 JetStream 可用）。
type NATSTarget struct {
	// Name 为检查项名称。
	Name string `koanf:"name"`
	// Servers 为服务器地址列表，如 nats://nats:4222。
	Servers []string `koanf:"servers" secret:"dsn"`
	// User 为用户名。
	User string `koanf:"user"`
	// Password 为口令。
	Password string `koanf:"password" secret:"optional"`
}

// TDengineTarget 是一个 TDengine 探测目标（经 taosAdapter）。
type TDengineTarget struct {
	// Name 为检查项名称。
	Name string `koanf:"name"`
	// Endpoints 为 taosAdapter 端点（host:port）。
	Endpoints []string `koanf:"endpoints"`
	// User 为账号。
	User string `koanf:"user"`
	// Password 为口令。
	Password string `koanf:"password" secret:"optional"`
}

// Config 是健康检查配置。
type Config struct {
	// Timeout 为单项检查超时，默认 5s。
	Timeout time.Duration `koanf:"timeout"`
	// Services 为服务的就绪探测（/readyz）。
	Services []HTTPTarget `koanf:"services"`
	// HTTP 为其他 HTTP 依赖（对象存储、可观测性组件等）。
	HTTP []HTTPTarget `koanf:"http"`
	// Postgres 为 PostgreSQL 目标。
	Postgres []PostgresTarget `koanf:"postgres"`
	// Valkey 为 Valkey 目标。
	Valkey []ValkeyTarget `koanf:"valkey"`
	// NATS 为 NATS 目标。
	NATS []NATSTarget `koanf:"nats"`
	// TDengine 为 TDengine 目标。
	TDengine []TDengineTarget `koanf:"tdengine"`
}

// DefaultConfig 返回默认配置（没有任何目标）。
func DefaultConfig() Config { return Config{Timeout: 5 * time.Second} }

// Count 返回目标总数。
func (c Config) Count() int {
	return len(c.Services) + len(c.HTTP) + len(c.Postgres) + len(c.Valkey) + len(c.NATS) + len(c.TDengine)
}

// Validate 校验配置：超时为正，检查项名称非空且唯一。
func (c Config) Validate() error {
	if c.Timeout <= 0 {
		return errors.New("health.timeout 必须为正数")
	}
	var names []string
	for _, t := range c.Services {
		names = append(names, "service:"+t.Name)
	}
	for _, t := range c.HTTP {
		names = append(names, "http:"+t.Name)
	}
	for _, t := range c.Postgres {
		names = append(names, "postgres:"+t.Name)
	}
	for _, t := range c.Valkey {
		names = append(names, "valkey:"+t.Name)
	}
	for _, t := range c.NATS {
		names = append(names, "nats:"+t.Name)
	}
	for _, t := range c.TDengine {
		names = append(names, "tdengine:"+t.Name)
	}
	seen := map[string]bool{}
	for _, n := range names {
		if n[len(n)-1] == ':' {
			return fmt.Errorf("健康检查目标 %q 缺少 name", n)
		}
		if seen[n] {
			return fmt.Errorf("健康检查目标 %q 重复", n)
		}
		seen[n] = true
	}
	return nil
}

// Checkers 按配置构造全部检查项。连接在每次检查时建立并在检查结束后关闭，探测结果反映当时的连通性。
func Checkers(cfg Config, client *http.Client) []health.Checker {
	out := make([]health.Checker, 0, cfg.Count())
	for _, t := range cfg.Services {
		out = append(out, httpChecker("service:"+t.Name, t.URL, client))
	}
	for _, t := range cfg.HTTP {
		out = append(out, httpChecker("http:"+t.Name, t.URL, client))
	}
	for _, t := range cfg.Postgres {
		out = append(out, postgresChecker(t))
	}
	for _, t := range cfg.Valkey {
		out = append(out, valkeyChecker(t))
	}
	for _, t := range cfg.NATS {
		out = append(out, natsChecker(t))
	}
	for _, t := range cfg.TDengine {
		out = append(out, tdengineChecker(t))
	}
	return out
}

// NewHTTPClient 返回探测使用的 HTTP 客户端（不跟随重定向，超时为 timeout）。
func NewHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func httpChecker(name, rawURL string, client *http.Client) health.Checker {
	shown := RedactURL(rawURL)
	return health.Func(name, func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, http.NoBody)
		if err != nil {
			return fmt.Errorf("构造请求 %s: %w", shown, unwrapURLError(err))
		}
		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("请求 %s: %w", shown, unwrapURLError(err))
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			return fmt.Errorf("%s 返回 HTTP %d", shown, resp.StatusCode)
		}
		return nil
	})
}

// RedactURL 返回可安全输出的 URL：去掉 userinfo、查询串与片段（其中可能携带口令或 secret 参数）。
// 无法解析的 URL 不回显原文，只返回占位符。
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<无法解析的 URL>"
	}
	u.User, u.RawQuery, u.ForceQuery, u.Fragment, u.RawFragment = nil, "", false, "", ""
	return u.String()
}

// unwrapURLError 去掉 *url.Error 的外层：其 Error() 会带出完整的原始 URL（含 userinfo 与查询串）。
func unwrapURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

func postgresChecker(t PostgresTarget) health.Checker {
	return health.Func("postgres:"+t.Name, func(ctx context.Context) error {
		cfg := db.DefaultConfig(applicationName)
		cfg.DSN, cfg.Password = t.DSN, t.Password
		if err := cfg.Validate(); err != nil {
			return err
		}
		d, err := db.Open(ctx, cfg, db.WithName(t.Name))
		if err != nil {
			return err
		}
		defer d.Close()
		return d.Ping(ctx)
	})
}

func valkeyChecker(t ValkeyTarget) health.Checker {
	return health.Func("valkey:"+t.Name, func(ctx context.Context) error {
		cfg := cache.DefaultConfig(applicationName)
		cfg.Addrs, cfg.Username, cfg.Password = t.Addrs, t.Username, t.Password
		if err := cfg.Validate(); err != nil {
			return err
		}
		c, err := cache.Open(cfg, cache.WithName(t.Name))
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return c.Checker().Check(ctx)
	})
}

func natsChecker(t NATSTarget) health.Checker {
	return health.Func("nats:"+t.Name, func(ctx context.Context) error {
		cfg := mq.DefaultConfig()
		cfg.Name = applicationName
		cfg.Servers, cfg.User, cfg.Password = t.Servers, t.User, t.Password
		conn, err := mq.Connect(ctx, cfg)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
		return conn.Checker().Check(ctx)
	})
}

func tdengineChecker(t TDengineTarget) health.Checker {
	return health.Func("tdengine:"+t.Name, func(ctx context.Context) error {
		cfg := tdx.DefaultConfig()
		cfg.Endpoints, cfg.User, cfg.Password = t.Endpoints, t.User, t.Password
		cfg.ReconnectRetries = 1
		c, err := tdx.Open(ctx, cfg, tdx.Deps{})
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return c.Checker().Check(ctx)
	})
}

// Result 是一次检查的汇总。
type Result struct {
	// Report 为各检查项的结果。
	Report health.Report
	// Attempts 为执行检查的轮数（--wait 时可能大于 1）。
	Attempts int
}

// Run 执行全部检查；wait > 0 时每隔 interval 重试，直到全部健康或超过 wait。
func Run(ctx context.Context, checkers []health.Checker, timeout, wait, interval time.Duration,
	clk clock.Clock,
) (Result, error) {
	if len(checkers) == 0 {
		return Result{}, errors.New("没有配置任何健康检查目标（health.services / postgres / valkey / nats / tdengine / http）")
	}
	reg := health.NewRegistry(timeout, 0)
	reg.Register(checkers...)
	reg.SetReady(true)
	deadline := clk.Now().Add(wait)
	attempts := 0
	for {
		attempts++
		rep := reg.Readiness(ctx)
		if rep.Up() || wait <= 0 || !clk.Now().Before(deadline) {
			return Result{Report: rep, Attempts: attempts}, nil
		}
		t := clk.NewTimer(interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return Result{Report: rep, Attempts: attempts}, ctx.Err()
		case <-t.C():
		}
	}
}

// SortedNames 返回报告中的检查项名称（字典序），供稳定输出。
func SortedNames(rep health.Report) []string {
	names := make([]string, 0, len(rep.Checks))
	for n := range rep.Checks {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
