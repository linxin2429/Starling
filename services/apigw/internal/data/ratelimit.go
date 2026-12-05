package data

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// RateLimits 实现 biz.RateLimiter（设计第 8.6 节）：biz.RateLimitLayers 的每一层一个 NewLayerLimiter（Valkey GCRA，
// 前缀 iot:rl:apigw:，单次调用不超过 ratelimit.valkey_timeout，故障降级进程内），限流器名 apigw_<层>（指标 limiter 标签）。
// 可并发使用。
type RateLimits struct {
	layers map[biz.RateLimitLayer]ratelimit.Limiter
}

var _ biz.RateLimiter = (*RateLimits)(nil)

// LimiterName 返回限流层的限流器名（iot_ratelimit_requests_total 与 iot_apigw_ratelimit_fallbacks_total 的 limiter）。
func LimiterName(layer biz.RateLimitLayer) string { return "apigw_" + string(layer) }

// NewRateLimits 创建各限流层；rl 为进程内共享的 iot_ratelimit_requests_total。
func NewRateLimits(rdb redis.UniversalClient, rl *ratelimit.Metrics, fallbacks FallbackMetrics, clk clock.Clock,
	cfg LayerConfig,
) (*RateLimits, error) {
	r := &RateLimits{layers: make(map[biz.RateLimitLayer]ratelimit.Limiter, len(biz.RateLimitLayers))}
	for _, layer := range biz.RateLimitLayers {
		l, err := NewLayerLimiter(rdb, rl, fallbacks, clk, LimiterName(layer), cfg)
		if err != nil {
			return nil, err
		}
		r.layers[layer] = l
	}
	return r, nil
}

// Allow 实现 biz.RateLimiter：超限返回 RATE_LIMITED（带 retry_after_ms）。限流参数非法（配置已校验，应用的 rate_limit 已由
// 回源规范化）属于实现缺陷，返回 INTERNAL，不以 INVALID_ARGUMENT 暴露给客户端。
func (r *RateLimits) Allow(ctx context.Context, layer biz.RateLimitLayer, key string, limit biz.Limit) error {
	l, ok := r.layers[layer]
	if !ok {
		return errorx.Internal(errorx.ReasonInternal, "限流层不存在").WithCause(fmt.Errorf("apigw: 限流层 %q", layer))
	}
	rl := ratelimit.Limit{Rate: limit.Rate, Burst: limit.Burst, Period: limit.Period}
	res, err := ratelimit.Allow(ctx, l, key, rl)
	if err != nil {
		return errorx.Internal(errorx.ReasonInternal, "限流参数非法").WithCause(err)
	}
	return res.Err()
}
