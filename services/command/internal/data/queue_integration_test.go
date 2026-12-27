//go:build integration

package data

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func TestQueue(t *testing.T) {
	ctx := t.Context()
	v, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, v.Terminate()) })
	cfg := cache.DefaultConfig("command-it")
	cfg.Addrs, cfg.Password = []string{v.Addr}, v.Password
	client, err := cache.Open(cfg, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	clk := clock.NewFake(clock.Real().Now().Truncate(time.Millisecond))
	q := NewQueue(client, clk, 1)
	_, first, _ := seed(t, clk.Now())
	device := biz.Key{TenantID: first.TenantID, ID: first.DeviceID}
	t.Run("numeric", func(t *testing.T) {
		id1, err := q.NumericID(ctx, device)
		require.NoError(t, err)
		id2, err := q.NumericID(ctx, device)
		require.NoError(t, err)
		require.Equal(t, id1+1, id2)
		require.NoError(t, client.Del(ctx, queueKey(device)+":nid").Err())
		clk.Advance(time.Minute)
		id, err := q.NumericID(ctx, device)
		require.NoError(t, err)
		require.Equal(t, clk.Now().Unix(), id)
		require.Greater(t, id, id2)
		require.NoError(t, q.LimitBroadcast(ctx, device))
		require.ErrorIs(t, q.LimitBroadcast(ctx, device), biz.ErrRate)
	})
	t.Run("capacity", func(t *testing.T) {
		second := first
		second.CreatedAt = first.CreatedAt.Add(time.Millisecond)
		second.ID = idgen.NewV7At(second.CreatedAt)
		second.Deadline = first.Deadline.Add(time.Hour)
		for _, value := range []*biz.Command{&second, &first, &first} {
			added, err := q.Add(ctx, *value, 2)
			require.NoError(t, err)
			require.True(t, added)
		}
		expireAt, err := client.PExpireTime(ctx, queueKey(device)).Result()
		require.NoError(t, err)
		require.Equal(t, second.Deadline.Add(time.Hour).UnixMilli(), expireAt.Milliseconds())
		third := first
		third.ID = idgen.NewV7At(second.CreatedAt.Add(time.Millisecond))
		added, err := q.Add(ctx, third, 2)
		require.NoError(t, err)
		require.False(t, added)
		members, err := q.Members(ctx, device)
		require.NoError(t, err)
		require.Equal(t, []uuid.UUID{first.ID, second.ID}, members)
		require.NoError(t, q.Remove(ctx, device, members))
		members, err = q.Members(ctx, device)
		require.NoError(t, err)
		require.Empty(t, members)
	})
	t.Run("generation", func(t *testing.T) { testGeneration(t, q, device) })
}

func testGeneration(t *testing.T, q *Queue, device biz.Key) {
	ctx := t.Context()
	slots, err := q.Unready(ctx)
	require.NoError(t, err)
	require.Len(t, slots, cache.SlotCount)
	needed, err := q.NeedsResend(ctx, device)
	require.NoError(t, err)
	require.True(t, needed)
	generation := idgen.New()
	require.NoError(t, q.Mark(ctx, slots, generation, false))
	slot := cache.Slot(queueKey(device))
	other := (slot + 1) % cache.SlotCount
	require.NoError(t, q.client.Del(ctx, markerKey(slot)).Err())
	next := idgen.New()
	require.NoError(t, q.Mark(ctx, []int{other}, next, false))
	require.NoError(t, q.Mark(ctx, slots, generation, true))
	missing, err := q.Unready(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []int{slot, other}, missing)
	require.NoError(t, q.Mark(ctx, missing, next, false))
	require.NoError(t, q.Mark(ctx, missing, next, true))
	needed, err = q.NeedsResend(ctx, device)
	require.NoError(t, err)
	require.False(t, needed)
	require.NoError(t, q.client.FlushAll(ctx).Err())
	needed, err = q.NeedsResend(ctx, device)
	require.NoError(t, err)
	require.True(t, needed)
}
