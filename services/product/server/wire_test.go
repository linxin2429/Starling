package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

func TestTenantLimiter(t *testing.T) {
	t.Parallel()
	m, err := ratelimit.NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	clk := clock.NewFake(time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC))
	l := newTenantLimiter(m, limiterTSLPublish, ratelimit.PerMinute(2), clk)
	a, b := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	ctx := context.Background()
	require.NoError(t, l.Allow(ctx, a))
	require.NoError(t, l.Allow(ctx, a))
	err = l.Allow(ctx, a)
	e := errorx.From(err)
	assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
	assert.Equal(t, errorx.ReasonRateLimited, e.Reason())
	assert.Equal(t, "30000", e.Metadata()["retry_after_ms"])
	require.NoError(t, l.Allow(ctx, b), "按租户计数")
	clk.Advance(30 * time.Second)
	require.NoError(t, l.Allow(ctx, a), "令牌恢复")

	bad := newTenantLimiter(m, limiterTSLCompute, ratelimit.Limit{}, clk)
	err = bad.Allow(ctx, a)
	require.Error(t, err, "规则非法时返回判定错误")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}
