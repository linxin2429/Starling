package data

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// RateLimitKeyPrefix 是 apigw 限流键在 Valkey 中的前缀（设计第 7.1 节：iot:rl:apigw:<维度>:<键>）。
const RateLimitKeyPrefix = "iot:rl:apigw:"

// AK 回源限额的键与限流器名（设计第 8.6 节「AK 回源」层；限流器名是 iot_ratelimit_requests_total 与
// iot_apigw_ratelimit_fallbacks_total 的 limiter 标签）。
const (
	akresKeyPrefix     = "akres:"
	akresGlobalKey     = "akres:all"
	LimiterAKRes       = "apigw_akres"
	LimiterAKResGlobal = "apigw_akres_global"
)

// FallbackMetrics 记录限流降级到进程内（Metrics 实现）。
type FallbackMetrics interface {
	RatelimitFallback(limiter string)
}

// LayerConfig 是一层分布式限流的公共参数（ratelimit.valkey_timeout / degraded_divisor / local_capacity）。
type LayerConfig struct {
	// ValkeyTimeout 为单次 Valkey 限流调用的上限，超时按故障降级。
	ValkeyTimeout time.Duration
	// DegradedDivisor 为降级到进程内时的限额除数。
	DegradedDivisor int
	// LocalCapacity 为进程内限流的键容量。
	LocalCapacity int
}

// NewLayerLimiter 返回一层分布式限流（设计第 8.6 节）：Valkey GCRA（前缀 iot:rl:apigw:，单次调用不超过 ValkeyTimeout）
// 出错时降级到进程内令牌桶（限额 ÷ DegradedDivisor），每次降级计 iot_apigw_ratelimit_fallbacks_total{limiter=name}；
// 整体经 ratelimit.Instrument 计 iot_ratelimit_requests_total{limiter=name}。降级是预期内的退化，错误只计数、不返回。
func NewLayerLimiter(rdb redis.UniversalClient, rl *ratelimit.Metrics, fallbacks FallbackMetrics, clk clock.Clock,
	name string, cfg LayerConfig,
) (ratelimit.Limiter, error) {
	if rdb == nil || rl == nil || fallbacks == nil || clk == nil || name == "" {
		return nil, errors.New("apigw: 限流层需要 Valkey 客户端、指标、时钟与名称")
	}
	if cfg.ValkeyTimeout <= 0 || cfg.DegradedDivisor < 1 || cfg.LocalCapacity < 1 {
		return nil, errors.New("apigw: 限流层参数非法")
	}
	primary := timeoutLimiter{
		next:    ratelimit.NewValkey(rdb, ratelimit.WithKeyPrefix(RateLimitKeyPrefix)),
		timeout: cfg.ValkeyTimeout,
	}
	secondary := degradedLimiter{
		next: ratelimit.NewLocal(cfg.LocalCapacity, ratelimit.WithClock(clk)), divisor: cfg.DegradedDivisor,
	}
	onError := func(context.Context, error) { fallbacks.RatelimitFallback(name) }
	return ratelimit.Instrument(ratelimit.Fallback(primary, secondary, onError), rl, name), nil
}

// timeoutLimiter 为每次调用设置上限（覆盖取连接、建连与命令重试）。
type timeoutLimiter struct {
	next    ratelimit.Limiter
	timeout time.Duration
}

func (l timeoutLimiter) AllowN(ctx context.Context, key string, limit ratelimit.Limit, n int,
) (ratelimit.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	return l.next.AllowN(ctx, key, limit, n)
}

// degradedLimiter 是降级时的进程内限流：速率与突发都除以 divisor（至少为 1）。
type degradedLimiter struct {
	next    ratelimit.Limiter
	divisor int
}

func (l degradedLimiter) AllowN(ctx context.Context, key string, limit ratelimit.Limit, n int,
) (ratelimit.Result, error) {
	limit.Rate = max(1, limit.Rate/l.divisor)
	limit.Burst = max(1, limit.Burst/l.divisor)
	return l.next.AllowN(ctx, key, limit, min(n, limit.Burst))
}

// RateLimitIPKey 返回限流键中的客户端 IP（设计第 7.1 节）：IPv4 原样，IPv6 聚合到 /64；无效地址为 unknown。
// 规范化由 biz.ClientIPKey 实现（AK 回源的合并键共用）。
func RateLimitIPKey(client netip.Addr) string { return biz.ClientIPKey(client) }

// ResolveLimitsConfig 是 AK 回源限额的参数。
type ResolveLimitsConfig struct {
	// IP 为按客户端 IP 的限额（ratelimit.access_key_resolve_ip）。
	IP ratelimit.Limit
	// Global 为每副本全局令牌桶（ratelimit.access_key_resolve_global）。
	Global ratelimit.Limit
	// Layer 为 akres 层的 Valkey 与降级参数。
	Layer LayerConfig
}

// ResolveLimits 实现 biz.ResolveLimiter（设计第 8.6 节「AK 回源」层）：akres:<IP> 为分布式限流层（Valkey + 进程内降级），
// 全局为每副本进程内令牌桶（3 个副本合计低于 iam 估算的 200 / 秒）。可并发使用。
type ResolveLimits struct {
	ip     ratelimit.Limiter
	global ratelimit.Limiter
	cfg    ResolveLimitsConfig
}

var _ biz.ResolveLimiter = (*ResolveLimits)(nil)

// NewResolveLimits 创建 AK 回源限额。
func NewResolveLimits(rdb redis.UniversalClient, rl *ratelimit.Metrics, fallbacks FallbackMetrics, clk clock.Clock,
	cfg ResolveLimitsConfig,
) (*ResolveLimits, error) {
	if err := errors.Join(cfg.IP.Validate(), cfg.Global.Validate()); err != nil {
		return nil, err
	}
	ip, err := NewLayerLimiter(rdb, rl, fallbacks, clk, LimiterAKRes, cfg.Layer)
	if err != nil {
		return nil, err
	}
	global := ratelimit.Instrument(ratelimit.NewLocal(1, ratelimit.WithClock(clk)), rl, LimiterAKResGlobal)
	return &ResolveLimits{ip: ip, global: global, cfg: cfg}, nil
}

// AllowIP 实现 biz.ResolveLimiter：超限返回 RATE_LIMITED（带 retry_after_ms）。
func (l *ResolveLimits) AllowIP(ctx context.Context, client netip.Addr) error {
	res, err := ratelimit.Allow(ctx, l.ip, akresKeyPrefix+RateLimitIPKey(client), l.cfg.IP)
	if err != nil {
		return err
	}
	return res.Err()
}

// AllowGlobal 实现 biz.ResolveLimiter。进程内令牌桶只会因参数非法出错（配置已校验）；出错时按超限处理（fail closed）。
func (l *ResolveLimits) AllowGlobal() (time.Duration, bool) {
	res, err := ratelimit.Allow(context.Background(), l.global, akresGlobalKey, l.cfg.Global)
	if err != nil {
		return time.Second, false
	}
	return res.RetryAfter, res.Allowed
}
