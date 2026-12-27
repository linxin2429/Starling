package session_test

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/session"
)

func newClient(t *testing.T) *cache.Client {
	t.Helper()
	cfg := cache.DefaultConfig("session-test")
	cfg.Addrs = []string{miniredis.RunT(t).Addr()}
	client, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestLookup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newClient(t)
	r := session.NewReader(c)
	_, err := r.Lookup(ctx, productKey, deviceName)
	require.ErrorIs(t, err, session.ErrNotFound)
	empty, err := r.LookupMany(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, empty)

	s := sample()
	key := session.Key(productKey, deviceName)
	require.NoError(t, c.HSet(ctx, key, session.Encode(s)).Err())
	got, err := r.Lookup(ctx, productKey, deviceName)
	require.NoError(t, err)
	assert.Equal(t, s, got)

	other := session.DeviceKey{ProductKey: productKey, DeviceName: "pump-0002"}
	known := session.DeviceKey{ProductKey: productKey, DeviceName: deviceName}
	keys := []session.DeviceKey{known, other, known}
	rows, err := r.LookupMany(ctx, keys)
	require.NoError(t, err)
	hit := session.Lookup{Session: s, Found: true}
	assert.Equal(t, []session.Lookup{hit, {}, hit}, rows)

	key = session.Key(other.ProductKey, other.DeviceName)
	require.NoError(t, c.HSet(ctx, key, "epoch", "1").Err())
	_, err = r.Lookup(ctx, other.ProductKey, other.DeviceName)
	require.ErrorIs(t, err, session.ErrInvalidSession)
	rows, err = r.LookupMany(ctx, keys)
	require.ErrorIs(t, err, session.ErrInvalidSession)
	require.Len(t, rows, 3)
	assert.Equal(t, hit, rows[0])
	assert.ErrorIs(t, rows[1].Err, session.ErrInvalidSession)
	assert.Equal(t, hit, rows[2])

	require.NoError(t, c.Set(ctx, key, "not a hash", 0).Err())
	rows, err = r.LookupMany(ctx, keys)
	require.ErrorIs(t, err, session.ErrInvalidSession)
	require.Len(t, rows, 3)
	assert.ErrorIs(t, rows[1].Err, session.ErrInvalidSession)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(rows[1].Err))
	assert.Equal(t, hit, rows[2])
}

func TestNodes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newClient(t)
	clk := clock.NewFake(sample().ConnectTime)
	r := session.NewReaderWithClock(c, clk)
	now := float64(clk.Now().UnixMilli())
	key := session.NodeIndexKey()
	require.NoError(t, c.ZAdd(ctx, key,
		redis.Z{Member: "old", Score: now - 1},
		redis.Z{Member: "expired", Score: now},
		redis.Z{Member: "alive", Score: now + 1},
		redis.Z{Member: "active", Score: now + 2},
	).Err())
	for _, tc := range []struct {
		name string
		want []string
	}{
		{"initial", []string{"alive", "active"}},
		{"after one millisecond", []string{"active"}},
		{"all expired", []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := r.Nodes(ctx)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			clk.Advance(time.Millisecond)
		})
	}
	require.NoError(t, c.ZAdd(ctx, key, redis.Z{Member: "node.*", Score: now + 100}).Err())
	_, err := r.Nodes(ctx)
	require.Error(t, err)
}

func TestReaderUnavailable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newClient(t)
	r := session.NewReader(c)
	require.NoError(t, c.Close())
	_, err := r.Lookup(ctx, productKey, deviceName)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	rows, err := r.LookupMany(ctx, []session.DeviceKey{{ProductKey: productKey, DeviceName: deviceName}})
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	assert.Nil(t, rows)
	_, err = r.Nodes(ctx)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
}
