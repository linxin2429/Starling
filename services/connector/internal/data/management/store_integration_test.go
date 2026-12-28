//go:build integration

package management

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

func TestStore(t *testing.T) {
	for _, mode := range []string{"no", "yes"} {
		t.Run("cluster="+mode, func(t *testing.T) {
			ctx := t.Context()
			password := rand.Text()
			ctr, err := tcvalkey.Run(ctx, testutil.ValkeyImage,
				testcontainers.WithCmdArgs("--cluster-enabled", mode, "--requirepass", password))
			testcontainers.CleanupContainer(t, ctr)
			require.NoError(t, err)
			url, err := ctr.ConnectionString(ctx)
			require.NoError(t, err)
			addr := strings.TrimPrefix(url, "redis://")
			plain := &redis.Options{Addr: addr, Password: password}
			if mode == "yes" {
				assignSlots(t, plain)
			}
			fault := &dropReply{}
			plain.Dialer = fault.dial(plain.NewDialer())
			var client redis.UniversalClient
			if mode == "yes" {
				client = redis.NewClusterClient(&redis.ClusterOptions{
					Addrs: []string{addr}, Password: password, Dialer: plain.Dialer,
					ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
						return []redis.ClusterSlot{{Start: 0, End: cache.SlotCount - 1, Nodes: []redis.ClusterNode{{Addr: addr}}}}, nil
					},
				})
			} else {
				client = redis.NewClient(plain)
			}
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			store := NewStore(&cache.Client{UniversalClient: client})
			testReservation(t, store)
			testRegistry(t, store)
			testLostReply(t, store, fault)
		})
	}
}

func assignSlots(t *testing.T, opts *redis.Options) {
	t.Helper()
	c := redis.NewClient(opts)
	defer func() { require.NoError(t, c.Close()) }()
	ctx := t.Context()
	require.NoError(t, c.ClusterAddSlotsRange(ctx, 0, cache.SlotCount-1).Err())
	require.Eventually(t, func() bool {
		info, err := c.ClusterInfo(ctx).Result()
		return err == nil && strings.Contains(info, "cluster_state:ok")
	}, 15*time.Second, 50*time.Millisecond)
}

func testReservation(t *testing.T, s *Store) {
	t.Helper()
	ctx := t.Context()
	r := admin.Request{TenantID: idgen.New(), DeviceID: idgen.New(), RequestID: uuid.New(), Owner: idgen.New()}
	v, err := s.Start(ctx, r)
	require.NoError(t, err)
	assert.Nil(t, v)
	key := requestKey(r)
	ttl, err := s.client.TTL(ctx, key).Result()
	require.NoError(t, err)
	assert.InDelta(t, 60, ttl.Seconds(), 1)
	duplicate := r
	duplicate.Owner = idgen.New()
	_, err = s.Start(ctx, duplicate)
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	require.Error(t, s.Finish(ctx, duplicate, nil), "错误的占位标记不能删除本次请求")
	changed := duplicate
	changed.DeviceID = idgen.New()
	_, err = s.Start(ctx, changed)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	assert.Contains(t, errorx.From(err).Metadata(), "field.request_id")
	other := duplicate
	other.TenantID = idgen.New()
	v, err = s.Start(ctx, other)
	require.NoError(t, err)
	assert.Nil(t, v)
	require.NoError(t, s.Finish(ctx, other, nil))
	require.NoError(t, s.Finish(ctx, other, nil), "释放重试幂等")
	assert.Zero(t, s.client.Exists(ctx, requestKey(other)).Val())
	result := &admin.Result{Session: admin.Session{
		TenantID: r.TenantID, DeviceID: r.DeviceID, Node: "node-1",
		DeviceName: "sensor-1", ProductKey: "product01", ConnectionID: "connection-1",
		Epoch: 10, MQTTVersion: "5", ConnectTime: time.UnixMilli(1700000000000).UTC(),
	}}
	require.NoError(t, s.Finish(ctx, r, result))
	require.NoError(t, s.Finish(ctx, r, result), "重复写入相同结果幂等")
	require.Error(t, s.Finish(ctx, duplicate, nil))
	ttl, err = s.client.TTL(ctx, key).Result()
	require.NoError(t, err)
	assert.InDelta(t, 24*time.Hour.Seconds(), ttl.Seconds(), 1)
	v, err = s.Start(ctx, duplicate)
	require.NoError(t, err)
	assert.Equal(t, result, v)
	for _, reason := range []string{errorx.ReasonTimeout, admin.ErrDeviceSessionNotFound.Reason()} {
		r.RequestID = uuid.New()
		_, err = s.Start(ctx, r)
		require.NoError(t, err)
		require.NoError(t, s.Finish(ctx, r, &admin.Result{Reason: reason}))
		v, err = s.Start(ctx, r)
		require.NoError(t, err)
		assert.Equal(t, &admin.Result{Reason: reason}, v)
	}
	require.NoError(t, s.client.Set(ctx, key, "corrupted", time.Minute).Err())
	_, err = s.Start(ctx, duplicate)
	require.ErrorIs(t, err, admin.ErrUnavailable)
}

func testRegistry(t *testing.T, s *Store) {
	t.Helper()
	ctx := t.Context()
	d := biz.Device{
		Key:      biz.Key{ProductKey: "testpk001", DeviceName: "sensor-1"},
		TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(),
	}
	key := session.Key(d.ProductKey, d.DeviceName)
	_, err := s.Lookup(ctx, d)
	require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound)
	require.NoError(t, s.client.HSet(ctx, key, "tid", "broken").Err())
	_, err = s.Lookup(ctx, d)
	require.ErrorIs(t, err, admin.ErrUnavailable)
	v := session.Session{
		TenantID: d.TenantID, ProductID: d.ProductID, DeviceID: d.DeviceID,
		Node: "node-1", Epoch: 42, Revision: 2, ConnectionID: "testpk001.sensor-1#42",
		MQTTVersion: "5", ConnectTime: time.UnixMilli(42).UTC(),
	}
	require.NoError(t, s.client.HSet(ctx, key, session.Encode(v)).Err())
	got, err := s.Lookup(ctx, d)
	require.NoError(t, err)
	assert.Equal(t, v.ConnectionID, got.ConnectionID)
	assert.Equal(t, v.ConnectTime, got.ConnectTime)
	for _, id := range []*uuid.UUID{&d.TenantID, &d.DeviceID, &d.ProductID} {
		original := *id
		*id = idgen.New()
		_, err = s.Lookup(ctx, d)
		require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound)
		*id = original
	}
	nodeKey := "iot:node:" + v.Node
	alive, err := s.Alive(ctx, v.Node)
	require.NoError(t, err)
	assert.False(t, alive)
	for lease, want := range map[string]bool{"alive:123": true, "reaped": false} {
		require.NoError(t, s.client.Set(ctx, nodeKey, lease, time.Minute).Err())
		alive, err = s.Alive(ctx, v.Node)
		require.NoError(t, err)
		assert.Equal(t, want, alive)
	}
	require.NoError(t, s.client.Set(ctx, nodeKey, "corrupted", time.Minute).Err())
	_, err = s.Alive(ctx, v.Node)
	require.ErrorIs(t, err, admin.ErrUnavailable)
}

// dropReply 让首次占位的真实应答在客户端读到之前丢失，同时统计网络上的实际 SET 次数。
type dropReply struct {
	writes atomic.Int32
	armed  atomic.Bool
}

type faultConn struct {
	net.Conn
	fault   *dropReply
	discard atomic.Bool
}

type dialer func(context.Context, string, string) (net.Conn, error)

func (f *dropReply) dial(next dialer) dialer {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := next(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &faultConn{Conn: c, fault: f}, nil
	}
}

func (c *faultConn) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("iot:sess:req:")) && bytes.Contains(p, []byte("\r\nNX\r\n")) {
		c.fault.writes.Add(1)
		if c.fault.armed.Swap(false) {
			c.discard.Store(true)
		}
	}
	return c.Conn.Write(p)
}

func (c *faultConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.discard.Swap(false) {
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

func testLostReply(t *testing.T, s *Store, f *dropReply) {
	t.Helper()
	ctx := t.Context()
	r := admin.Request{TenantID: idgen.New(), DeviceID: idgen.New(), RequestID: uuid.New(), Owner: idgen.New()}
	f.writes.Store(0)
	f.armed.Store(true)
	_, err := s.Start(ctx, r)
	require.ErrorIs(t, err, admin.ErrUnavailable)
	assert.Equal(t, int32(1), f.writes.Load(), "占位应答丢失时不自动重发")
	assert.Equal(t, int64(1), s.client.Exists(ctx, requestKey(r)).Val())
	require.NoError(t, s.Finish(ctx, r, nil), "占位结果未知时按拥有者条件释放")
}
