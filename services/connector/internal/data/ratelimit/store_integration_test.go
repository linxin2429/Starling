//go:build integration

package ratelimit

import (
	"net/netip"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	limit "github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
)

func TestSharedValkeyAdmission(t *testing.T) {
	ctx := t.Context()
	instance, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, instance.Terminate()) })
	admin := instance.NewClient(t)
	pass := idgen.NewString()
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "connector", "on", ">"+pass,
		"resetkeys", "~iot:rl:connector:*", "+@all", "-@admin", "-@dangerous", "-keys", "-scan", "-randomkey", "resetchannels").Err())

	cfg := conf.DefaultConfig()
	cfg.Admission.IP = limit.PerMinute(1)
	cfg.Admission.DeviceConnect = limit.PerMinute(1)
	cfg.Admission.TenantConnect = limit.PerMinute(1)
	clk := clock.Real()
	open := func() *Store {
		client := redis.NewClient(&redis.Options{Addr: instance.Addr, Username: "connector", Password: pass, MaxRetries: -1, ContextTimeoutEnabled: true})
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		require.ErrorContains(t, client.Get(ctx, "iot:unrelated:denied").Err(), "NOPERM")
		log, metrics := dependencies(clk)
		s, err := New(&cfg, client, clk, log, metrics, nil)
		require.NoError(t, err)
		return s
	}
	first, second := open(), open()
	ip := netip.MustParseAddr("2001:db8::1")
	require.True(t, first.AllowIP(ctx, ip))
	require.False(t, second.AllowIP(ctx, ip))
	d := biz.Device{TenantID: idgen.New(), Key: biz.Key{ProductKey: "product1", DeviceName: "device1"}}
	node1, node2 := admission.New(first, clk), admission.New(second, clk)
	require.Equal(t, biz.Accepted, node1.Device(ctx, d))
	// 模拟设备切到另一节点，阈值和封禁都需跨连接池生效。
	require.Equal(t, biz.RateLimited, node2.Device(ctx, d))
	require.True(t, first.Banned(ctx, d))
	require.Equal(t, biz.RateLimited, node1.Device(ctx, d))
	id := idgen.Compact(d.TenantID)
	ban := "iot:rl:connector:ban:" + id + ":{product1.device1}"
	require.Equal(t, "1", admin.Get(ctx, ban).Val())
	ttl, err := admin.TTL(ctx, ban).Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, time.Minute)
	require.Greater(t, ttl, 50*time.Second)
	for _, key := range []string{
		"iot:rl:connector:ip:{2001:db8::1}",
		"iot:rl:connector:dev:" + id + ":{product1.device1}",
		"iot:rl:connector:tenant:{" + id + "}",
	} {
		require.Positive(t, admin.TTL(ctx, key).Val(), key)
	}
	// 同租户的另一台设备只触发租户限额，不可被错误封禁。
	other := d
	other.DeviceName = "device2"
	require.Equal(t, biz.RateLimited, node2.Device(ctx, other))
	require.False(t, first.Banned(ctx, other))
	d.TenantID = idgen.New()
	require.Equal(t, biz.Accepted, node2.Device(ctx, d))
}
