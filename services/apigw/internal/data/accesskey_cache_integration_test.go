//go:build integration

package data_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// newRequestClient 返回一个测试独占逻辑库上的请求路径客户端（读超时 200ms）。
func newRequestClient(t *testing.T) *redis.Client {
	t.Helper()
	db := int(nextDB.Add(1))
	require.Less(t, db, 16, "逻辑库不足")
	rdb := redis.NewClient(&redis.Options{
		Addr: valkey.Addr, Password: valkey.Password, DB: db, ReadTimeout: 200 * time.Millisecond,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// TestNonceStoreValkey：nonce 键为 iot:nonce:apigw:<AK>:<nonce>，TTL 为调用方给出的 2 × 时间窗，重复占用返回 false。
func TestNonceStoreValkey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rdb := newRequestClient(t)
	m, err := data.NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	s, err := data.NewNonceStore(rdb, m)
	require.NoError(t, err)

	fresh, err := s.Claim(ctx, "ak1-x:nonce-0123456789abcdef", 10*time.Minute)
	require.NoError(t, err)
	assert.True(t, fresh)
	ttl, err := rdb.PTTL(ctx, "iot:nonce:apigw:ak1-x:nonce-0123456789abcdef").Result()
	require.NoError(t, err)
	assert.InDelta(t, 10*time.Minute, ttl, float64(5*time.Second))

	fresh, err = s.Claim(ctx, "ak1-x:nonce-0123456789abcdef", 10*time.Minute)
	require.NoError(t, err)
	assert.False(t, fresh, "重放")
}

// TestResolveLimitsValkey：akres 层在 Valkey 中按 iot:rl:apigw:akres:<IP> 计数（多副本共享），IPv6 按 /64 聚合；
// 超限返回 RATE_LIMITED，不降级。
func TestResolveLimitsValkey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rdb := newRequestClient(t)
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	rl, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	cfg := data.ResolveLimitsConfig{
		IP:     ratelimit.Limit{Rate: 1, Burst: 2, Period: time.Minute},
		Global: ratelimit.PerSecond(100),
		Layer:  data.LayerConfig{ValkeyTimeout: 100 * time.Millisecond, DegradedDivisor: 5, LocalCapacity: 10},
	}
	// 两个副本共享 Valkey 中的计数
	a, err := data.NewResolveLimits(rdb, rl, m, clock.Real(), cfg)
	require.NoError(t, err)
	b, err := data.NewResolveLimits(rdb, rl, m, clock.Real(), cfg)
	require.NoError(t, err)

	v6a, v6b := netip.MustParseAddr("2001:db8:1:2::a"), netip.MustParseAddr("2001:db8:1:2::b")
	require.NoError(t, a.AllowIP(ctx, v6a))
	require.NoError(t, b.AllowIP(ctx, v6b))
	err = a.AllowIP(ctx, v6b)
	require.Error(t, err, "同一 /64 共享限额，两个副本共享计数")
	e := errorx.From(err)
	assert.Equal(t, "RATE_LIMITED", e.Reason())
	assert.NotEmpty(t, e.Metadata()["retry_after_ms"])

	require.NoError(t, a.AllowIP(ctx, netip.MustParseAddr("10.1.2.3")))
	n, err := rdb.Exists(ctx, "iot:rl:apigw:akres:10.1.2.3", "iot:rl:apigw:akres:2001:db8:1:2::/64").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)
	assert.Zero(t, metricValue(t, reg, "iot_apigw_ratelimit_fallbacks_total", nil), "Valkey 正常时不降级")
}
