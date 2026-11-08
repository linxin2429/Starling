package tdx

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

func TestGuardCheck(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	clk := clock.NewFake(t1)
	g, err := NewGuard(DefaultGuardConfig(), clk, reg)
	require.NoError(t, err)

	q := func() *Query {
		return NewQuery("iot_d90", "event").Select(Col("ts")).Tenant(tid).TimeRange(t0, t1).Limit(100)
	}
	tests := []struct {
		name string
		q    *Query
		keep time.Duration
		want error
	}{
		{"ok", q(), 90 * 24 * time.Hour, nil},
		{"no_keep", q(), 0, nil},
		{"points", q().Limit(10_001), 0, ErrQueryPoints},
		{"devices", q().Devices(make([]string, 101)...), 0, ErrQueryPoints},
		{"slimit", q().PartitionByTbname().SLimit(101), 0, ErrQueryPoints},
		{"range", q(), 12 * time.Hour, ErrQueryRange},
	}
	for _, tt := range tests {
		err := g.Check(tt.q, tt.keep)
		if tt.want == nil {
			assert.NoError(t, err, tt.name)
		} else {
			assert.ErrorIs(t, err, tt.want, tt.name)
		}
	}
	assert.InDelta(t, 3, testutil.ToFloat64(g.rejected.WithLabelValues("points")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(g.rejected.WithLabelValues("range")), 0)
}

func TestGuardAcquire(t *testing.T) {
	t.Parallel()
	g, err := NewGuard(GuardConfig{MaxConcurrentPerTenant: 2, MaxPoints: 10, MaxDevices: 1}, nil, nil)
	require.NoError(t, err)
	r1, err := g.Acquire("a")
	require.NoError(t, err)
	r2, err := g.Acquire("a")
	require.NoError(t, err)
	_, err = g.Acquire("a")
	require.ErrorIs(t, err, ErrQueryConcurrency)
	rb, err := g.Acquire("b")
	require.NoError(t, err, "租户之间互不影响")
	r1()
	r1() // 重复释放无副作用
	r3, err := g.Acquire("a")
	require.NoError(t, err)
	r2()
	r3()
	rb()
	assert.Empty(t, g.inflight)

	_, err = NewGuard(GuardConfig{}, nil, nil)
	require.Error(t, err)
	reg := prometheus.NewRegistry()
	_, err = NewGuard(DefaultGuardConfig(), nil, reg)
	require.NoError(t, err)
	_, err = NewGuard(DefaultGuardConfig(), nil, reg)
	require.Error(t, err, "重复注册")
}
