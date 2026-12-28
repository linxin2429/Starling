package usage_test

import (
	"testing"
	"time"
	"uuid"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/usage"
)

func newReader(t *testing.T, now time.Time) (*cache.Client, *usage.Reader) {
	t.Helper()
	server := miniredis.RunT(t)
	server.SetTime(now)
	cfg := cache.DefaultConfig("usage-test")
	cfg.Addrs = []string{server.Addr()}
	client, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client, usage.NewReader(client)
}

func TestReadUsage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	boundary := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	prev := boundary.Add(-time.Millisecond)
	now := boundary.Add(15 * time.Second)
	c, r := newReader(t, now)
	a, b := uuid.MustParse(tenantA), uuid.MustParse(tenantB)
	tenants := []uuid.UUID{b, a}
	result, err := r.Read(ctx, tenants, prev)
	require.NoError(t, err)
	require.Equal(t, map[uuid.UUID]usage.Snapshot{a: {}, b: {}}, result)
	node := func(count int64, offset time.Duration) string {
		n, err := usage.Connection{Count: count, ExpiresMS: now.Add(offset).UnixMilli()}.Encode()
		require.NoError(t, err)
		return n
	}
	require.NoError(t, c.HSet(ctx, usage.ConnectionKey(a), "expired", node(32, -time.Millisecond), "boundary", node(8, 0),
		"alive", node(6, time.Millisecond), "other", node(2, time.Second)).Err())
	require.NoError(t, c.HSet(ctx, usage.DailyKey(a, prev), "a", "21:31:34:5", "b", "10:20:7:1").Err())
	require.NoError(t, c.HSet(ctx, usage.DailyKey(a, boundary), "a", "16:12:1:4").Err())
	require.NoError(t, c.HSet(ctx, usage.ConnectionKey(b), "node", node(1, time.Second)).Err())
	require.NoError(t, c.HSet(ctx, usage.DailyKey(b, prev), "a", "1:500:17:0").Err())
	result, err = r.Read(ctx, tenants, prev)
	require.NoError(t, err)
	require.Equal(t, map[uuid.UUID]usage.Snapshot{
		a: {Connections: 8, Daily: usage.Daily{Messages: 31, Bytes: 51, Points: 41, Rejected: 6}},
		b: {Connections: 1, Daily: usage.Daily{Messages: 1, Bytes: 500, Points: 17}},
	}, result)
	require.NoError(t, c.HSet(ctx, usage.ConnectionKey(b), "broken", "bad").Err())
	totals, err := r.ReadDaily(ctx, tenants, boundary)
	require.NoError(t, err, "日结算不依赖连接数据")
	require.Equal(t, map[uuid.UUID]usage.Daily{
		a: {Messages: 16, Bytes: 12, Points: 1, Rejected: 4}, b: {},
	}, totals)
}

func TestUsageRejectsInvalidPages(t *testing.T) {
	t.Parallel()
	at := time.Unix(1700000000, 0)
	_, r := newReader(t, at)
	a := uuid.MustParse(tenantA)
	for _, ids := range [][]uuid.UUID{nil, {uuid.Nil()}, {a, a}, make([]uuid.UUID, 101)} {
		got, err := r.Read(t.Context(), ids, at)
		require.Nil(t, got)
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	_, err := r.Read(t.Context(), []uuid.UUID{a}, time.Time{})
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestUsageDoesNotHideErrorsAsZero(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Unix(1700000000, 0)
	a, b := uuid.MustParse(tenantA), uuid.MustParse(tenantB)
	page := []uuid.UUID{a, b}
	for _, tc := range []struct {
		name, key, first, last string
	}{
		{"daily malformed", usage.DailyKey(b, now), "1:1:1:1", "0:99:0"},
		{"connection malformed", usage.ConnectionKey(b), "2:1700000000001", "-1:0"},
		{"daily overflow", usage.DailyKey(b, now), "0:0:0:9223372036854775807", "0:0:0:1"},
		{"connections overflow", usage.ConnectionKey(b), "9223372036854775807:1700000000001", "1:1700000000001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, r := newReader(t, now)
			require.NoError(t, c.HSet(ctx, tc.key, "n", tc.first, "m", tc.last).Err())
			got, err := r.Read(ctx, page, now)
			require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
			require.Nil(t, got)
		})
	}
	c, r := newReader(t, now)
	require.NoError(t, c.Set(ctx, usage.DailyKey(b, now), "not a hash", 0).Err())
	got, err := r.ReadDaily(ctx, page, now)
	require.Nil(t, got)
	require.Error(t, err)
}
