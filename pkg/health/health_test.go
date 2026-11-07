package health_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/health"
)

func TestReadinessRequiresReadyFlag(t *testing.T) {
	t.Parallel()
	r := health.NewRegistry(0, 0)
	assert.True(t, r.Liveness(context.Background()).Up())

	rep := r.Readiness(context.Background())
	assert.False(t, rep.Up(), "默认未就绪")
	r.SetReady(true)
	assert.True(t, r.Ready())
	assert.True(t, r.Readiness(context.Background()).Up(), "无检查项且已就绪")
}

func TestReadinessAggregatesChecks(t *testing.T) {
	t.Parallel()
	r := health.NewRegistry(50*time.Millisecond, 0)
	r.SetReady(true)
	r.Register(
		health.Func("db", func(context.Context) error { return nil }),
		health.Func("nats", func(context.Context) error { return errors.New("断开") }),
		health.Func("slow", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }),
	)
	rep := r.Readiness(context.Background())
	assert.False(t, rep.Up())
	require.Len(t, rep.Checks, 3)
	assert.Equal(t, health.StatusUp, rep.Checks["db"].Status)
	assert.Equal(t, "断开", rep.Checks["nats"].Error)
	assert.Equal(t, health.StatusDown, rep.Checks["slow"].Status)
}

func TestReadinessTimesOutStuckCheck(t *testing.T) {
	t.Parallel()
	r := health.NewRegistry(20*time.Millisecond, 0)
	r.SetReady(true)
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	r.Register(health.Func("stuck", func(context.Context) error { <-block; return nil }))
	rep := r.Readiness(context.Background())
	assert.Equal(t, "检查超时", rep.Checks["stuck"].Error)
}

func TestReadinessCache(t *testing.T) {
	t.Parallel()
	r := health.NewRegistry(time.Second, time.Hour)
	r.SetReady(true)
	var calls atomic.Int32
	r.Register(health.Func("db", func(context.Context) error { calls.Add(1); return nil }))
	r.Readiness(context.Background())
	r.Readiness(context.Background())
	assert.Equal(t, int32(1), calls.Load(), "缓存期内不重复检查")

	r.Register(health.Func("cache", func(context.Context) error { return nil })) // 注册新检查使缓存失效
	r.Readiness(context.Background())
	assert.Equal(t, int32(2), calls.Load())
}
