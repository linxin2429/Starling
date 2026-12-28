//go:build integration

package usage_test

import (
	"crypto/rand"
	"testing"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/usage"
)

func TestUsageReadOnlyPage(t *testing.T) {
	ctx := t.Context()
	v, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, v.Terminate()) })
	admin := v.NewClient(t)
	now, err := admin.Time(ctx).Result()
	require.NoError(t, err)
	const user = "data-writer"
	password := rand.Text()
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", user, "reset", "on", ">"+password,
		"%R~iot:proc:quota:*", "%R~iot:node:conn:*", "+@connection", "+time", "+hvals", "+hset").Err())
	cfg := cache.DefaultConfig("usage-reader")
	cfg.Addrs, cfg.Username, cfg.Password = []string{v.Addr}, user, password
	c, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	ids := make([]uuid.UUID, 100)
	for i := range ids {
		id := uuid.UUID(idgen.New())
		ids[i] = id
		node, err := usage.Connection{Count: int64(i + 1), ExpiresMS: now.Add(time.Minute).UnixMilli()}.Encode()
		require.NoError(t, err)
		old, err := usage.Connection{Count: 999, ExpiresMS: now.Add(-time.Minute).UnixMilli()}.Encode()
		require.NoError(t, err)
		require.NoError(t, admin.HSet(ctx, usage.ConnectionKey(id), "alive", node, "expired", old).Err())
		require.NoError(t, admin.HSet(ctx, usage.DailyKey(id, now), idgen.NewString(), "2:3:4:5", idgen.NewString(), "4:3:2:1").Err())
	}
	results, err := usage.NewReader(c).Read(ctx, ids, now)
	require.NoError(t, err)
	require.Len(t, results, len(ids))
	for i, id := range ids {
		require.Equal(t, usage.Snapshot{Connections: int64(i + 1), Daily: usage.Daily{Messages: 6, Bytes: 6, Points: 6, Rejected: 6}}, results[id])
		for _, key := range []string{usage.ConnectionKey(id), usage.DailyKey(id, now)} {
			require.True(t, redis.HasErrorPrefix(c.HSet(ctx, key, "alter", "0").Err(), "NOPERM"))
		}
	}
	require.True(t, redis.HasErrorPrefix(c.HVals(ctx, "iot:node:index").Err(), "NOPERM"))
}
