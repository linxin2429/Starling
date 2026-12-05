package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

var testLayerConfig = data.LayerConfig{ValkeyTimeout: 100 * time.Millisecond, DegradedDivisor: 2, LocalCapacity: 100}

// TestRateLimitsFallback：Valkey 不可用时每一层都降级到进程内（限额 ÷ degraded_divisor），按层计
// iot_apigw_ratelimit_fallbacks_total{limiter="apigw_<层>"}，各层与各键分别计数。
func TestRateLimitsFallback(t *testing.T) {
	t.Parallel()
	m, reg := newMetrics(t)
	rl, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	l, err := data.NewRateLimits(deadValkey(t), rl, m, clock.NewFake(akT0), testLayerConfig)
	require.NoError(t, err)
	ctx := context.Background()
	limit := biz.Limit{Rate: 10, Burst: 4, Period: time.Second}
	for _, layer := range biz.RateLimitLayers {
		key := string(layer) + ":k"
		require.NoError(t, l.Allow(ctx, layer, key, limit))
		require.NoError(t, l.Allow(ctx, layer, key, limit))
		err := l.Allow(ctx, layer, key, limit)
		require.Error(t, err, "%s：降级后突发为 4 ÷ 2", layer)
		e := errorx.From(err)
		assert.Equal(t, errorx.ReasonRateLimited, e.Reason())
		assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
		assert.NotEmpty(t, e.Metadata()["retry_after_ms"])
		require.NoError(t, l.Allow(ctx, layer, string(layer)+":other", limit), "%s：按键分别计数", layer)
		name := data.LimiterName(layer)
		assert.Equal(t, 4.0, metricValue(t, reg, "iot_apigw_ratelimit_fallbacks_total",
			map[string]string{"limiter": name}), name)
		assert.Equal(t, 1.0, metricValue(t, reg, "iot_ratelimit_requests_total",
			map[string]string{"limiter": name, "result": "limited"}), name)
	}
	assert.Equal(t, "apigw_anon_refresh", data.LimiterName(biz.LayerAnonRefresh))
}

// TestRateLimitsInternalErrors：未知的层与非法的限流参数属于实现缺陷，返回 INTERNAL（不以 INVALID_ARGUMENT 暴露给客户端）。
func TestRateLimitsInternalErrors(t *testing.T) {
	t.Parallel()
	m, reg := newMetrics(t)
	rl, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	l, err := data.NewRateLimits(deadValkey(t), rl, m, clock.Real(), testLayerConfig)
	require.NoError(t, err)
	err = l.Allow(context.Background(), "nope", "nope:k", biz.Limit{Rate: 1, Burst: 1, Period: time.Second})
	assert.Equal(t, errorx.CodeInternal, errorx.From(err).Code())
	err = l.Allow(context.Background(), biz.LayerIP, "ip:k", biz.Limit{Rate: 1, Period: time.Second})
	assert.Equal(t, errorx.CodeInternal, errorx.From(err).Code())
	assert.Zero(t, metricValue(t, reg, "iot_apigw_ratelimit_fallbacks_total", nil), "参数错误不降级")

	_, err = data.NewRateLimits(nil, rl, m, clock.Real(), testLayerConfig)
	require.Error(t, err)
}
