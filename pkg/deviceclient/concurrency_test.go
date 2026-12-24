package deviceclient

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
)

func startRead(ctx context.Context, c *Cache, opts ...ReadOption) <-chan result {
	done := make(chan result, 1)
	go func() {
		v, err := c.AuthContext(ctx, testPK, testDN, opts...)
		done <- result{v, err}
	}()
	return done
}

func TestWaiters(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.read(t, testDN)
		e.clk.Advance(time.Second)
		after := LoadedAfter(e.clk.Now())
		release := make(chan struct{})
		e.resolve = func(ctx context.Context, _ deviceKey, n int64) (*devicev1.DeviceAuthContext, error) {
			<-release
			assert.NoError(t, ctx.Err(), "取消等待不得取消共享回源")
			return authAt(n), nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		first := startRead(ctx, e.cache, after)
		synctest.Wait()
		waiters := make([]<-chan result, 20)
		for i := range waiters {
			waiters[i] = startRead(t.Context(), e.cache, after)
		}
		synctest.Wait()
		assert.Equal(t, int64(2), e.calls.Load())
		cancel()
		require.ErrorIs(t, (<-first).err, context.Canceled)
		_, err := e.cache.Recheck(ctx, testPK, testDN)
		require.ErrorIs(t, err, context.Canceled)
		close(release)
		for _, done := range waiters {
			r := <-done
			require.NoError(t, r.err)
			assert.Equal(t, e.clk.Now(), r.entry.LoadTime)
			assert.Equal(t, int64(2), r.entry.Context.GetRevision())
		}
		assert.Equal(t, int64(2), e.calls.Load())
	})
}

func TestConcurrentStrongerRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		first   []ReadOption
		advance time.Duration
	}{
		{"首次不需要密钥", []ReadOption{WithoutSecret()}, 0},
		{"首次早于代标记", nil, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEnv(t)
				release := make(chan struct{})
				e.resolve = func(_ context.Context, _ deviceKey, n int64) (*devicev1.DeviceAuthContext, error) {
					<-release
					return authAt(n), nil
				}
				ctx := t.Context()
				first := startRead(ctx, e.cache, tc.first...)
				synctest.Wait()
				e.clk.Advance(tc.advance)
				stronger := startRead(ctx, e.cache, LoadedAfter(e.clk.Now()))
				synctest.Wait()
				assert.Equal(t, int64(1), e.calls.Load())
				close(release)
				a, b := <-first, <-stronger
				require.NoError(t, a.err)
				require.NoError(t, b.err)
				assert.Equal(t, int64(1), a.entry.Context.GetRevision())
				assert.Equal(t, int64(2), b.entry.Context.GetRevision())
				assert.Equal(t, testSecret, b.entry.Context.GetDeviceSecret())
				assert.Equal(t, e.clk.Now(), b.entry.LoadTime)
				assert.Equal(t, int64(2), e.calls.Load())
			})
		})
	}
}

func TestLoadDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.resolve = func(ctx context.Context, _ deviceKey, _ int64) (*devicev1.DeviceAuthContext, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		_, err := e.cache.AuthContext(t.Context(), testPK, testDN)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.False(t, e.cache.Cached(testPK, testDN))
	})
}

func TestRefreshAndExpire(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		c := e.cache
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()
		synctest.Wait()
		e.read(t, "older")
		first := e.read(t, testDN, WithoutSecret())
		synctest.Wait()
		assert.Equal(t, 1, e.clk.Waiters())
		NewChangedHandler(c).Reset()
		synctest.Wait()
		assert.Equal(t, first.LoadTime, e.read(t, testDN, WithoutSecret()).LoadTime)
		e.clk.Advance(time.Millisecond)
		synctest.Wait()
		assert.Equal(t, int64(2), e.calls.Load())
		e.clk.Advance(time.Millisecond)
		synctest.Wait()
		assert.Equal(t, int64(3), e.calls.Load())
		assert.False(t, c.Cached(testPK, testDN), "复核保持证书路径无密钥")
		assert.Equal(t, int64(3), e.read(t, testDN, WithoutSecret()).Context.GetRevision())
		e.clk.Advance(2 * time.Millisecond)
		synctest.Wait()
		assert.Equal(t, int64(4), e.read(t, "older").Context.GetRevision())
		assert.InDelta(t, 2, testutil.ToFloat64(c.metrics.refreshes.WithLabelValues(success)), 0)
		e.clk.Advance(c.opts.TTL)
		synctest.Wait()
		assert.Zero(t, c.entries.Len(), "到期应主动清理缓存")
		assert.Empty(t, c.expiries)
		e.read(t, testDN)
		c.markStale()
		synctest.Wait()
		cancel()
		require.NoError(t, <-done)
		assert.Zero(t, e.clk.Waiters())
	})
}

func TestResetWhileLoading(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := e.cache
	e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
		c.markStale()
		return authAt(1), nil
	}
	e.read(t, testDN)
	k, _, ok := c.pendingRead()
	require.True(t, ok)
	assert.Equal(t, deviceKey{testPK, testDN}, k)
	c.markStale()
	c.observe(k, observation{id: testDevice, revision: 2})
	_, _, ok = c.pendingRead()
	assert.False(t, ok, "已失效条目不能经后台复核重新加载")
	e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
		e.clk.Advance(c.opts.TTL)
		return authAt(3), nil
	}
	e.read(t, testDN)
	assert.False(t, c.Cached(testPK, testDN), "回源已超过 TTL 不保留引用")
}

func TestEarlierExpirationReplacesTimer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		c := e.cache
		c.opts.TTLJitter = 0.1
		c.jitter = func() float64 { return 1 }
		e.read(t, "later")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()
		synctest.Wait()
		assert.Equal(t, 1, e.clk.Waiters())
		c.jitter = func() float64 { return 0 }
		e.read(t, testDN)
		synctest.Wait()
		assert.Equal(t, 1, e.clk.Waiters())
		e.clk.Advance(270 * time.Second)
		synctest.Wait()
		assert.Equal(t, 1, c.entries.Len())
		assert.True(t, c.Cached(testPK, "later"))
		cancel()
		require.NoError(t, <-done)
		assert.Zero(t, e.clk.Waiters())
	})
}
