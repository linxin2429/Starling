package scriptclient

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

type tokens string

func (t tokens) Token(context.Context) (string, error) { return string(t), nil }

func script() ScriptRef {
	return ScriptRef{
		TenantID:  uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a1"),
		ProductID: uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000b1"),
		Version:   4,
	}
}

func config() Config {
	return Config{Pools: map[string]grpcx.ClientConfig{"p0": {Target: "passthrough:///p0"}}}
}

func TestRouting(t *testing.T) {
	t.Parallel()
	dedicated := map[uuid.UUID]string{script().TenantID: "d0", script().ProductID: "d0"}
	names := []string{"p2", "p10", "d0", "p0"}
	// 与服务实现独立算出的 FNV-1a 32 位向量，按字节序为 p0、p10、p2。
	for _, tt := range []struct{ suffix, want string }{
		{"a1", "d0"}, {"b1", "d0"}, {"a2", "p2"}, {"a3", "p0"}, {"a7", "p10"},
	} {
		id := uuid.MustParse("0190F3C2-7A4B-7C3D-8E5F-0000000000" + tt.suffix)
		for range 2 {
			before := slices.Clone(names)
			got, err := RoutePool(names, dedicated, id)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, before, names)
			slices.Reverse(names)
		}
	}
	for _, tt := range []struct {
		names    []string
		reserved map[uuid.UUID]string
	}{
		{nil, nil},
		{[]string{"d0"}, dedicated},
		{[]string{"p0"}, dedicated},
		{[]string{"p0", "p0"}, nil},
		{[]string{"P1"}, nil},
		{[]string{"-p"}, nil},
		{[]string{"p_*"}, nil},
		{[]string{"012345678901234567890123456789012"}, nil},
		{[]string{"p0", "d0"}, map[uuid.UUID]string{uuid.Nil: "d0"}},
	} {
		_, err := RoutePool(tt.names, tt.reserved, script().TenantID)
		assert.Error(t, err)
	}
}

func TestConfig(t *testing.T) {
	t.Parallel()
	var cfg Config
	err := conf.Load(&cfg, conf.WithEnvPrefix("C_"), conf.WithEnviron(func() []string {
		return []string{
			"C_POOLS__P0__TARGET=dns:///pool-0:9000",
			"C_POOLS__P0__MAX_ATTEMPTS=1",
			"C_POOLS__P1__TARGET=dns:///pool-1:9000",
			"C_DEDICATED__" + script().TenantID.String() + "=p1",
			"C_MAX_IN_FLIGHT_PER_POOL=32",
			"C_TENANT_WAIT=1s",
			"C_POOL_BREAKER__WATCH_PERIOD=90s",
		}
	}))
	require.NoError(t, err)
	cfg = cfg.defaults()
	assert.Equal(t, "p1", cfg.Dedicated[script().TenantID])
	assert.Equal(t, time.Second, cfg.TenantWait)
	assert.Equal(t, 2, cfg.MaxInFlightPerTenant)
	assert.Equal(t, 32, cfg.MaxInFlightPerPool)
	assert.Equal(t, PoolBreaker{Failures: 5, ProbeInterval: 2 * time.Second, MaxProbeInterval: 30 * time.Second, CloseSuccesses: 3, WatchPeriod: 90 * time.Second}, cfg.PoolBreaker)
	assert.Equal(t, time.Minute, config().defaults().PoolBreaker.WatchPeriod)
	assert.Equal(t, 200*time.Millisecond, config().defaults().TenantWait)
	for name, alter := range map[string]func(*Config){
		"no pools":          func(c *Config) { c.Pools = nil },
		"missing address":   func(c *Config) { c.Pools["p1"] = grpcx.ClientConfig{} },
		"retry":             func(c *Config) { c.Pools["p0"] = grpcx.DefaultClientConfig("p0") },
		"negative attempts": func(c *Config) { c.Pools["p0"] = grpcx.ClientConfig{Target: "p0", MaxAttempts: -1} },
		"tenant slots":      func(c *Config) { c.MaxInFlightPerTenant = 17 },
		"pool slots":        func(c *Config) { c.MaxInFlightPerPool = -1 },
		"wait":              func(c *Config) { c.TenantWait = -1 },
		"threshold":         func(c *Config) { c.PoolBreaker.Failures = -1 },
		"watch":             func(c *Config) { c.PoolBreaker.WatchPeriod = -1 },
		"recovery":          func(c *Config) { c.PoolBreaker.CloseSuccesses = -1 },
		"probe":             func(c *Config) { c.PoolBreaker.ProbeInterval = -1 },
		"maximum":           func(c *Config) { c.PoolBreaker.MaxProbeInterval = time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := config()
			alter(&cfg)
			require.Error(t, cfg.Validate())
			c, err := New(cfg, tokens("service"), nil, nil)
			require.Error(t, err)
			assert.Nil(t, c)
		})
	}
}

func TestLifecycle(t *testing.T) {
	t.Parallel()
	_, err := New(config(), nil, nil, nil)
	require.Error(t, err)
	_, err = New(config(), tokens("service"), nil, nil, WithClock(nil))
	require.Error(t, err)
	cfg := config()
	cfg.Pools["broken"] = grpcx.ClientConfig{Target: "broken", TLS: grpcx.TLSConfig{Enabled: true, CAFile: "missing.client.pem"}}
	_, err = New(cfg, tokens("service"), nil, nil)
	require.ErrorContains(t, err, "broken")
	reg := prometheus.NewRegistry()
	cfg = config()
	cfg.Pools["d0"] = grpcx.ClientConfig{Target: "passthrough:///d0"}
	cfg.Dedicated = map[uuid.UUID]string{script().TenantID: "d0"}
	c, err := New(cfg, tokens("service"), reg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(t.Context())) })
	delete(cfg.Dedicated, script().TenantID)
	delete(cfg.Pools, "d0")
	assert.True(t, c.PoolAvailable("d0"))
	assert.False(t, c.PoolAvailable("unknown"))
	assert.Equal(t, "d0", c.Pool(script().TenantID))
	_, err = New(config(), tokens("service"), reg, nil)
	require.ErrorContains(t, err, "注册指标")
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 3)
	for _, f := range families {
		require.Len(t, f.Metric, 2)
		for _, m := range f.Metric {
			require.Len(t, m.Label, 1)
			assert.Equal(t, "pool", m.Label[0].GetName())
			assert.Zero(t, m.GetGauge().GetValue())
			assert.Zero(t, m.GetCounter().GetValue())
		}
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() { assert.NoError(t, c.Close(t.Context())) })
	}
	wg.Wait()
	assert.False(t, c.PoolAvailable("p0"))
	_, err = c.Decode(t.Context(), script(), []Input{{ID: "a"}})
	assert.ErrorIs(t, err, ErrPoolUnavailable)
}
