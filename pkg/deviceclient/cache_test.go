package deviceclient

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

type resolverFunc func(context.Context, string, string) (*devicev1.DeviceAuthContext, error)

func (f resolverFunc) ResolveDeviceAuthContext(ctx context.Context, pk, dn string) (*devicev1.DeviceAuthContext, error) {
	return f(ctx, pk, dn)
}

type cacheEnv struct {
	cache   *Cache
	clk     *clock.Fake
	calls   atomic.Int64
	resolve func(ctx context.Context, k deviceKey, n int64) (*devicev1.DeviceAuthContext, error)
}

func newEnv(t *testing.T) *cacheEnv {
	t.Helper()
	e := &cacheEnv{clk: clock.NewFake(time.Unix(10, 0))}
	resolver := resolverFunc(func(ctx context.Context, pk, dn string) (*devicev1.DeviceAuthContext, error) {
		n := e.calls.Add(1)
		if e.resolve != nil {
			return e.resolve(ctx, deviceKey{pk, dn}, n)
		}
		return authAt(n), nil
	})
	e.cache = NewCache(resolver, Options{
		Clock: e.clk, TTL: 5 * time.Minute, MaxEntries: 2, MaxNegativeEntries: 1,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, e.cache.initErr)
	return e
}

func (e *cacheEnv) read(t *testing.T, dn string, opts ...ReadOption) Entry {
	t.Helper()
	r, err := e.cache.AuthContext(t.Context(), testPK, dn, opts...)
	require.NoError(t, err)
	return r
}

func TestOptions(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	opts := Options{}
	opts.defaults()
	assert.NoError(t, opts.validate())
	assert.NotNil(t, opts.Clock)
	opts.Clock = nil
	assert.Equal(t, DefaultOptions(), opts)
	assert.Equal(t, "device-auth-cache", e.cache.Name())
	for _, o := range []Options{
		{MaxEntries: -1},
		{MaxNegativeEntries: -1},
		{TTL: -1},
		{TTLJitter: math.NaN()},
		{TTLJitter: 1},
		{NegativeTTL: 31 * time.Second},
		{TTL: time.Second, NegativeTTL: 2 * time.Second},
		{LoadTimeout: -1},
		{RecheckInterval: -1},
		{RefreshRate: -1},
		{Registerer: e.cache.opts.Registerer},
	} {
		c := NewCache(e.cache.resolver, o)
		require.Error(t, c.Run(t.Context()))
		assert.False(t, c.Cached(testPK, testDN))
		_, err := c.AuthContext(t.Context(), testPK, testDN)
		require.Error(t, err)
		_, err = NewBroadcast(nil, nil, c)
		require.Error(t, err)
	}
	require.Error(t, NewCache(nil, Options{}).Run(t.Context()))
	_, err := e.cache.AuthContext(t.Context(), "", testDN)
	require.Error(t, err)
	_, err = e.cache.AuthContext(t.Context(), testPK, testDN, LoadedAfter(e.clk.Now().Add(time.Second)))
	require.Error(t, err)
	assert.Zero(t, e.calls.Load())
}

func TestReadIdentityAndAge(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := e.cache
	k := deviceKey{testPK, testDN}
	start := e.clk.Now()
	e.resolve = func(_ context.Context, got deviceKey, n int64) (*devicev1.DeviceAuthContext, error) {
		assert.Equal(t, k, got)
		e.clk.Advance(time.Second)
		return authAt(n), nil
	}
	assert.False(t, c.Cached(testPK, testDN))
	a := e.read(t, testDN, WithoutSecret())
	assert.Equal(t, start, a.LoadTime)
	assert.Empty(t, a.Context.GetDeviceSecret())
	cached, hit := c.entries.Peek(k)
	require.True(t, hit)
	assert.Empty(t, cached.Context.GetDeviceSecret())
	assert.True(t, c.Cached(testPK, testDN, WithoutSecret(), LoadedAfter(start)))
	assert.False(t, c.Cached(testPK, testDN))
	a.Context.DeviceSecret = "altered"
	assert.Empty(t, e.read(t, testDN, WithoutSecret()).Context.GetDeviceSecret())
	assert.Equal(t, int64(1), e.calls.Load())
	b := e.read(t, testDN)
	assert.Equal(t, testSecret, b.Context.GetDeviceSecret())
	b.Context.DeviceSecret = "altered"
	assert.Equal(t, testSecret, e.read(t, testDN).Context.GetDeviceSecret())
	assert.Empty(t, e.read(t, testDN, WithoutSecret()).Context.GetDeviceSecret())
	assert.Equal(t, b.LoadTime, e.read(t, testDN).LoadTime)
	assert.Equal(t, int64(2), e.calls.Load())
	after := e.clk.Now()
	assert.False(t, c.Cached(testPK, testDN, LoadedAfter(after), LoadedAfter(start)))
	assert.Equal(t, after, e.read(t, testDN, LoadedAfter(after)).LoadTime)
	assert.Equal(t, int64(3), e.calls.Load())
}

func TestRecheckRate(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := e.cache
	ctx := t.Context()
	original := e.read(t, testDN)
	e.clk.Advance(time.Second)
	a, err := c.Recheck(ctx, testPK, testDN)
	require.NoError(t, err)
	assert.Greater(t, a.Context.GetRevision(), original.Context.GetRevision())
	e.clk.Advance(10*time.Second - time.Nanosecond)
	b, err := c.Recheck(ctx, testPK, testDN)
	require.NoError(t, err)
	assert.Equal(t, a.LoadTime, b.LoadTime)
	assert.Equal(t, int64(2), e.calls.Load())
	_, err = c.Recheck(ctx, testPK, "another")
	require.NoError(t, err)
	assert.Equal(t, int64(3), e.calls.Load())
	e.clk.Advance(time.Nanosecond)
	d, err := c.Recheck(ctx, testPK, testDN)
	require.NoError(t, err)
	assert.Equal(t, e.clk.Now(), d.LoadTime)
	assert.Equal(t, int64(4), e.calls.Load())
	assert.InDelta(t, 3, testutil.ToFloat64(c.metrics.rechecks.WithLabelValues(success)), 0)
	e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
		return nil, errorx.Unavailable(errorx.ReasonUnavailable, testSecret)
	}
	e.clk.Advance(10 * time.Second)
	_, err = c.Recheck(ctx, testPK, testDN)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), testSecret)
	assert.Equal(t, d.LoadTime, e.read(t, testDN).LoadTime)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.rechecks.WithLabelValues(failure)), 0)
}

func TestTTLJitterAndReclamation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ratio float64
		ttl   time.Duration
	}{{0, 270 * time.Second}, {0.5, 300 * time.Second}, {1, 330 * time.Second}} {
		e := newEnv(t)
		c := e.cache
		c.opts.TTLJitter = 0.1
		c.jitter = func() float64 { return tc.ratio }
		e.read(t, testDN)
		e.clk.Advance(tc.ttl - time.Nanosecond)
		assert.True(t, c.Cached(testPK, testDN))
		e.clk.Advance(time.Nanosecond)
		assert.False(t, c.Cached(testPK, testDN))
		assert.Equal(t, 1, c.entries.Len(), "Cached 不移除过期数据")
		assert.Equal(t, int64(2), e.read(t, testDN).Context.GetRevision())
		assert.Len(t, c.expiries, 1)
		e.clk.Advance(tc.ttl)
		assert.Nil(t, c.expireDue())
		assert.Empty(t, c.expiries)
		assert.Nil(t, c.expiries[:1][0], "堆底层数组不得保留已到期密钥")
	}
}

func TestCapacityAndNegativeTTL(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := e.cache
	e.read(t, testDN)
	e.read(t, "second")
	assert.True(t, c.Cached(testPK, testDN))
	e.read(t, "third")
	assert.False(t, c.Cached(testPK, testDN), "Cached 不改变 LRU 次序")
	assert.True(t, c.Cached(testPK, "second"))
	assert.Len(t, c.expiries, 2)
	e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
		return nil, missingDevice()
	}
	ctx := t.Context()
	_, err := c.Recheck(ctx, testPK, "second")
	require.ErrorIs(t, err, missingDevice())
	assert.True(t, c.Cached(testPK, "second"))
	assert.Len(t, c.expiries, 1)
	e.clk.Advance(30*time.Second - time.Nanosecond)
	_, err = c.AuthContext(ctx, testPK, "second")
	require.ErrorIs(t, err, missingDevice())
	assert.NotContains(t, err.Error(), testSecret)
	assert.Equal(t, int64(4), e.calls.Load())
	assert.False(t, c.Cached(testPK, "second", LoadedAfter(e.clk.Now())))
	e.clk.Advance(time.Nanosecond)
	assert.False(t, c.Cached(testPK, "second"))
	_, err = c.AuthContext(ctx, testPK, "second")
	require.ErrorIs(t, err, missingDevice())
	_, err = c.AuthContext(ctx, testPK, "absent")
	require.ErrorIs(t, err, missingDevice())
	assert.Equal(t, int64(6), e.calls.Load())
	assert.True(t, c.Cached(testPK, "third"), "负缓存不能淘汰正缓存")
	assert.False(t, c.Cached(testPK, "second"))
	for _, dn := range []string{testDN, "second", "other"} {
		assert.True(t, c.observe(deviceKey{testPK, dn}, observation{id: testDevice, revision: 3}))
	}
	assert.Equal(t, 2, c.observations.Len())
	for _, kind := range []string{positive, negative, observed} {
		assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.evictions.WithLabelValues(kind)), 0, kind)
	}
}

func TestRejectInvalidContext(t *testing.T) {
	t.Parallel()
	for _, alter := range []func(*devicev1.DeviceAuthContext){
		func(v *devicev1.DeviceAuthContext) { v.TenantId = "bad" },
		func(v *devicev1.DeviceAuthContext) { v.ProductId = "00000000-0000-0000-0000-000000000000" },
		func(v *devicev1.DeviceAuthContext) { v.DeviceId = "" },
		func(v *devicev1.DeviceAuthContext) { v.DeviceSecret = "" },
		func(v *devicev1.DeviceAuthContext) { v.Revision = 0 },
		func(v *devicev1.DeviceAuthContext) { v.CredentialRevision = 0 },
	} {
		e := newEnv(t)
		e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
			v := authAt(1)
			alter(v)
			return v, nil
		}
		_, err := e.cache.AuthContext(t.Context(), testPK, testDN)
		require.Error(t, err)
		assert.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
		assert.False(t, e.cache.Cached(testPK, testDN))
		assert.NotContains(t, err.Error(), testSecret)
	}
}
