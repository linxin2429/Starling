package ratelimit

import (
	"context"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	limit "github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

func dependencies(clk clock.Clock) (*telemetry.Logger, *telemetry.Metrics) {
	return telemetry.NewLogger(slog.New(slog.DiscardHandler), clk), telemetry.New(prometheus.NewRegistry())
}

// 关闭的客户端用于验证 Valkey 故障路径，正常访问由集成测试负责。
func offlineClient(t *testing.T) *redis.Client {
	t.Helper()
	r := redis.NewClient(&redis.Options{MaxRetries: -1})
	require.NoError(t, r.Close())
	return r
}

func TestUnavailableValkey(t *testing.T) {
	t.Parallel()
	cfg := conf.DefaultConfig()
	cfg.Admission.IP = limit.PerSecond(1)
	cfg.Admission.DeviceConnect = limit.PerMinute(1)
	cfg.Admission.TenantConnect = limit.PerSecond(1)
	clk := clock.NewFake(time.Unix(1800000000, 0))
	log, metrics := dependencies(clk)
	store, err := New(&cfg, offlineClient(t), clk, log, metrics, nil)
	require.NoError(t, err)
	gate := admission.New(store, clk)
	d := biz.Device{TenantID: idgen.New(), Key: biz.Key{ProductKey: "product1", DeviceName: "device1"}}
	ctx := t.Context()
	require.Equal(t, biz.Accepted, gate.Preflight(ctx, d.Key, "192.0.2.1:1234"))
	require.Equal(t, biz.RateLimited, gate.Preflight(ctx, d.Key, "192.0.2.1:2222"))
	require.Equal(t, biz.Accepted, gate.Device(ctx, d))
	require.Equal(t, biz.RateLimited, gate.Device(ctx, d))
	require.False(t, store.Banned(ctx, d))
	d.DeviceName = "device2"
	require.Equal(t, biz.RateLimited, gate.Device(ctx, d))
	clk.Advance(time.Minute)
	require.Equal(t, biz.Accepted, gate.Device(ctx, d))
	require.Equal(t, biz.Accepted, gate.Preflight(ctx, d.Key, "192.0.2.1:2222"))
	require.False(t, gate.Blocked(d.Key, "192.0.2.1:2222"))
	require.False(t, store.allow(ctx, "invalid", limit.Limit{}))
	// 未配置部署黑名单时，后台组件一直等待取消。
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, store.Run(stopped, nil))
}

func TestStartupValidation(t *testing.T) {
	t.Parallel()
	fake := clock.NewFake(time.Unix(1800000000, 0))
	log, metrics := dependencies(fake)
	offline := offlineClient(t)
	_, err := New(nil, offline, fake, log, metrics, nil)
	require.Error(t, err)
	for _, mutate := range []func(*conf.Config){
		func(c *conf.Config) { c.Admission.BlocklistInterval = 0 },
		func(c *conf.Config) { c.Admission.IP.Rate = 0 },
		func(c *conf.Config) { c.Admission.BlocklistPath = filepath.Join(t.TempDir(), "absent", "list") },
		func(c *conf.Config) { c.Admission.BlocklistPath = filepath.Join(t.TempDir(), "absent") },
	} {
		cfg := conf.DefaultConfig()
		mutate(&cfg)
		_, err = New(&cfg, offline, fake, log, metrics, nil)
		require.Error(t, err)
	}
}

func TestBlocklistValidation(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"", "null", "keys: []", "cidrs: [", "cidrs: [bad-prefix]", "client_ids: [bad-id]",
		"cidrs: []\n---\nclient_ids: []", "cidrs: []\ncidrs: []",
	} {
		_, err := parseList([]byte(raw))
		require.Error(t, err)
	}
	cfg := conf.DefaultConfig()
	cfg.Admission.BlocklistPath = filepath.Join(t.TempDir(), "list.yaml")
	raw := []byte("cidrs: [192.0.2.7/24, '2001:db8::/32', '::ffff:198.51.100.0/120']\nclient_ids: [product1.device1]\n")
	require.NoError(t, os.WriteFile(cfg.Admission.BlocklistPath, raw, 0o600))
	clk := clock.Real()
	log, metrics := dependencies(clk)
	store, err := New(&cfg, offlineClient(t), clk, log, metrics, nil)
	require.NoError(t, err)
	g := admission.New(store, clk)
	for _, remote := range []string{"192.0.2.8:7", "198.51.100.5:9", "[2001:db8::9]:444", "[::ffff:192.0.2.9]:1234"} {
		require.True(t, g.Blocked(biz.Key{}, remote), remote)
	}
	require.False(t, g.Blocked(biz.Key{}, "203.0.113.7:123"))
	k := biz.Key{ProductKey: "product1", DeviceName: "device1"}
	require.Equal(t, biz.Banned, g.Preflight(t.Context(), k, "203.0.113.7:123"))
	changed, err := store.reload()
	require.NoError(t, err)
	require.False(t, changed)
}

func TestBlocklistReload(t *testing.T) {
	t.Parallel()
	cfg := conf.DefaultConfig()
	file := filepath.Join(t.TempDir(), "list.yaml")
	cfg.Admission.BlocklistPath = file
	write := func(s string) { require.NoError(t, os.WriteFile(file, []byte(s), 0o600)) }
	write("cidrs: [192.0.2.1/32]")
	clk := clock.NewFake(time.Unix(1800000000, 0))
	log, metrics := dependencies(clk)
	store, err := New(&cfg, offlineClient(t), clk, log, metrics, nil)
	require.NoError(t, err)
	g := admission.New(store, clk)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	kicks := atomic.Int32{}
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx, func() { kicks.Add(1) }) }()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, time.Second, time.Millisecond)
	write("cidrs: [invalid]")
	clk.Advance(cfg.Admission.BlocklistInterval)
	failed := metrics.Reloads.WithLabelValues("blocklist", "failed")
	require.Eventually(t, func() bool { return testutil.ToFloat64(failed) == 1 }, time.Second, time.Millisecond)
	require.True(t, g.Blocked(biz.Key{}, "192.0.2.1:8"))
	require.Zero(t, kicks.Load())
	write("cidrs: [198.51.100.0/24]")
	clk.Advance(cfg.Admission.BlocklistInterval)
	require.Eventually(t, func() bool { return kicks.Load() == 1 }, time.Second, time.Millisecond)
	require.False(t, g.Blocked(biz.Key{}, "192.0.2.1:8"))
	require.True(t, g.Blocked(biz.Key{}, "198.51.100.5:8"))
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.Reloads.WithLabelValues("blocklist", "ok")))
	cancel()
	require.NoError(t, <-done)
	require.Zero(t, clk.Waiters())
}

func FuzzBlocklist(f *testing.F) {
	f.Add([]byte("cidrs: [192.0.2.0/24]\nclient_ids: [product1.device1]"))
	f.Add([]byte("client_ids: []"))
	f.Add([]byte("cidrs: [bad-entry]"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		list, err := parseList(raw)
		if err != nil {
			return
		}
		var s Store
		s.blocklist.Store(list)
		for k := range list.clients {
			require.True(t, s.Blocked(k, netip.Addr{}))
		}
		for _, group := range list.networks {
			for p := range group {
				require.True(t, s.Blocked(biz.Key{}, p.Addr()))
			}
		}
	})
}
