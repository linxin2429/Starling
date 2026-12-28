//go:build integration

package data

import (
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func TestValkeyAdapters(t *testing.T) {
	addr, err := url.Parse(mqtest.StartValkey(t))
	require.NoError(t, err)
	cfg := cache.DefaultConfig("processor")
	cfg.Addrs = []string{addr.Host}
	client, err := cache.Open(cfg, cache.WithContextTimeout())
	require.NoError(t, err)
	clk := clock.NewFake(time.Unix(3000000, 0))
	c := breaker(t, clk, "valkey", CircuitPolicy{Failures: 1, CloseSuccesses: 1, ProbeInterval: time.Minute})
	w := NewWindow(client, clk, c)
	t.Run("先处理重发报文", func(t *testing.T) {
		checkWindow(t, client, NewWindow(client, clk, breaker(t, clk, "valkey", CircuitPolicy{Failures: 5})))
	})
	s := NewSessions(session.NewReaderWithClock(client, clk), c)
	devices := []biz.DeviceRef{
		{ProductKey: "Product1", DeviceName: "meter0"},
		{ProductKey: "Product1", DeviceName: "meter1"},
		{ProductKey: "Product1", DeviceName: "meter2"},
	}
	ctx := t.Context()
	require.NoError(t, client.Set(ctx, session.Key("Product1", "meter1"), "broken", time.Minute).Err())
	online := session.Session{
		TenantID: idgen.New(), DeviceID: idgen.New(), ProductID: idgen.New(), Node: "node-1", ConnectionID: "Product1.meter2#9",
		Epoch: 9, ConnectTime: clk.Now(), Revision: 1, MQTTVersion: "3.1.1",
	}
	require.NoError(t, client.HSet(ctx, session.Key("Product1", "meter2"), session.Encode(online)).Err())
	rows, err := s.Lookup(ctx, devices)
	require.NoError(t, err)
	require.False(t, rows[0].Found)
	require.ErrorIs(t, rows[1].Err, session.ErrInvalidSession)
	require.True(t, rows[2].Found)
	require.Equal(t, online.DeviceID, rows[2].DeviceID)
	require.Equal(t, online.Epoch, rows[2].Epoch)
	require.NoError(t, client.Close())
	_, err = s.Lookup(ctx, devices)
	require.Error(t, err)
	_, err = s.Lookup(ctx, devices)
	require.Error(t, err)
	_, err = w.Lookup(ctx, nil)
	require.Error(t, err)
	require.Error(t, w.Record(ctx, nil))
}

func checkWindow(t *testing.T, client *cache.Client, w *Window) {
	t.Helper()
	ctx := t.Context()
	key := biz.DedupKey{
		TenantID: idgen.New(), DeviceID: idgen.New(), Bucket: 10000,
		Digest: [8]byte{0, 0, 0xfe, 4, 6, 13, 9, 90}, Source: [2]byte{0xff, 0},
	}
	name := prefix(key) + strconv.FormatInt(key.Bucket, 10)
	require.NoError(t, w.Record(ctx, []biz.DedupEntry{{Key: key, Code: 6103}, {Key: key, Code: 200}}))
	ttl, err := client.TTL(ctx, name).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 14*time.Minute)
	require.LessOrEqual(t, ttl, 15*time.Minute)
	value, err := client.HGet(ctx, name, string(key.Digest[:])).Result()
	require.NoError(t, err)
	require.Equal(t, "6103\xff\x00", value)
	early, late, other := key, key, key
	early.Bucket -= 2
	early.Source = [2]byte{5, 6}
	late.Bucket -= 3
	other.TenantID = idgen.New()
	hits, err := w.Lookup(ctx, []biz.DedupKey{key, early, late, other})
	require.NoError(t, err)
	require.Equal(t, []biz.DedupHit{{Found: true, Own: true, Code: 6103}, {Found: true, Code: 6103}, {}, {}}, hits)
	for _, bad := range []string{"2", "wrong"} {
		require.NoError(t, client.HSet(ctx, name, string(key.Digest[:]), bad).Err())
		_, err = w.Lookup(ctx, []biz.DedupKey{key})
		require.Error(t, err)
	}
}
