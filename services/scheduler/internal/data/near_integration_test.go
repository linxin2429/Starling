//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestNearIndex(t *testing.T) {
	ctx := t.Context()
	v := deps.Valkey
	cfg := conf.DefaultConfig().Cache
	cfg.Addrs, cfg.Username, cfg.Password = []string{v.Addr}, "default", v.Password
	c, err := cache.Open(cfg, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	now := time.Unix(1700000000, 0)
	clk := clock.NewFake(now)
	a, b := NewNearIndex(c, clk, "a"), NewNearIndex(c, clk, "b")
	entries := []biz.NearEntry{
		{ID: idgen.New(), TenantID: idgen.New(), Shard: 1, DueAt: now},
		{ID: idgen.New(), TenantID: idgen.New(), Shard: 3, DueAt: now.Add(time.Second)},
	}
	admin := v.NewClient(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, admin.FlushDB(ctx).Err())
	})
	// 近端提示本身允许超时和重放，先核对一整轮成功读写。下方对暂停期间的每次尝试单独计时。
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		require.NoError(check, a.Add(ctx, entries))
		due, err := b.Due(ctx, []int{1, 2, 3}, now)
		require.NoError(check, err)
		require.Equal(check, []int{1}, due)
		key := "iot:sch:{01}:due"
		members, err := admin.ZRange(ctx, key, 0, -1).Result()
		require.NoError(check, err)
		require.Equal(check, []string{idgen.Compact(entries[0].TenantID) + ":" + idgen.Compact(entries[0].ID)}, members)
		require.Positive(check, admin.TTL(ctx, key).Val())
		require.NoError(check, b.Trim(ctx, 1, now.Add(time.Millisecond)))
		due, err = a.Due(ctx, []int{1, 2, 3}, now.Add(time.Second))
		require.NoError(check, err)
		require.Equal(check, []int{3}, due)
		_, err = a.Refresh(ctx, true)
		require.NoError(check, err)
		members, err = b.Refresh(ctx, true)
		require.NoError(check, err)
		require.ElementsMatch(check, []string{"a", "b"}, members)
		members, err = a.Refresh(ctx, false)
		require.NoError(check, err)
		require.Equal(check, []string{"b"}, members)
		clk.Advance(6 * time.Second)
		members, err = a.Refresh(ctx, true)
		require.NoError(check, err)
		require.Equal(check, []string{"a"}, members)
	}, 2*time.Second, 20*time.Millisecond)
	require.NoError(t, admin.Do(ctx, "CLIENT", "PAUSE", 1000, "ALL").Err())
	for _, op := range []func() error{
		func() error { return a.Add(ctx, entries) },
		func() error { _, err := a.Due(ctx, []int{1}, now); return err },
		func() error { return a.Trim(ctx, 1, now) },
		func() error { _, err := a.Refresh(ctx, false); return err },
	} {
		start := time.Now()
		require.Error(t, op())
		require.Less(t, time.Since(start), 150*time.Millisecond)
	}
}
