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
	clk := clock.NewFake(time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC))
	// 密钥操作按设备数扣减：每秒 20 台、突发 40
	l := newTenantLimiter(m, limiterSecret, ratelimit.Limit{Rate: 20, Burst: 40, Period: time.Second}, clk)
	a, b := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	ctx := context.Background()
	require.NoError(t, l.AllowN(ctx, a, 30))
	require.NoError(t, l.AllowN(ctx, a, 10))
	err = l.AllowN(ctx, a, 1)
	e := errorx.From(err)
	assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
	assert.Equal(t, errorx.ReasonRateLimited, e.Reason())
	assert.Equal(t, "50", e.Metadata()["retry_after_ms"])
	require.NoError(t, l.AllowN(ctx, b, 40), "按租户计数")
	clk.Advance(500 * time.Millisecond)
	require.NoError(t, l.AllowN(ctx, a, 10), "令牌恢复")

	err = l.AllowN(ctx, b, 41)
	require.Error(t, err, "超过突发上限的单次请求永远无法放行")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	bad := newTenantLimiter(m, limiterBatch, ratelimit.Limit{}, clk)
	err = bad.AllowN(ctx, a, 1)
	require.Error(t, err, "规则非法时返回判定错误")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestRequiredStreams(t *testing.T) {
	t.Parallel()
	names := func(partitions int) []string {
		streams := requiredStreams(partitions)
		out := make([]string, 0, len(streams))
		for _, s := range streams {
			out = append(out, s.Name)
		}
		return out
	}
	assert.Equal(t, []string{
		"DOMAIN", "AUDIT", "DLQ", "TASKS", "EVENTS_0", "UPLINK_0",
		"EVENTS_1", "UPLINK_1",
	}, names(2))
	assert.Contains(t, requiredStreams(2)[7].Subjects, "iot.up.1.sim")
	assert.Len(t, names(8), 20, "DOMAIN、AUDIT、DLQ、TASKS、EVENTS_0..7 与 UPLINK_0..7")
}
