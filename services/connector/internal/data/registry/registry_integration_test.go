//go:build integration

package registry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestRegistry(t *testing.T) {
	for _, mode := range []string{"standalone", "cluster"} {
		t.Run(mode, func(t *testing.T) {
			r, addr := openRegistry(t, mode == "cluster")
			ctx := t.Context()
			require.NoError(t, r.LoadGenerations(ctx))
			t.Run("claim", func(t *testing.T) { testClaim(t, r) })
			t.Run("revocation", func(t *testing.T) { testWatermark(t, r) })
			t.Run("lease", func(t *testing.T) { testLease(t, r) })
			t.Run("lease-age", func(t *testing.T) { testLeaseAge(t, r) })
			t.Run("tenant", func(t *testing.T) { testTenant(t, r) })
			t.Run("unknown", func(t *testing.T) { testUnknown(t, r, addr, mode == "cluster") })
			t.Run("late-claim", func(t *testing.T) { testLateClaim(t, r, addr, mode == "cluster") })
		})
	}
}

type endpoint struct{ host, password string }

// 与 deploy/valkey/start.sh 中 connector 的授权一致。
var connectorRights = []string{
	"resetkeys", "~iot:sess:*", "~iot:node:*", "~iot:rl:connector:*",
	"+@all", "-@admin", "-@dangerous", "-keys", "-scan", "-randomkey", "resetchannels",
}

func grantConnector(t *testing.T, admin *redis.Client, password string) {
	t.Helper()
	args := make([]any, 0, 5+len(connectorRights))
	args = append(args, "ACL", "SETUSER", "connector", "on", ">"+password)
	for _, right := range connectorRights {
		args = append(args, right)
	}
	require.NoError(t, admin.Do(t.Context(), args...).Err())
}

func openRegistry(t *testing.T, cluster bool) (*Registry, endpoint) {
	t.Helper()
	ctx := t.Context()
	args := []string{"--appendonly", "yes", "--appendfsync", "always"}
	if cluster {
		args = append(args, "--cluster-enabled", "yes")
	}
	ctr, err := tcvalkey.Run(ctx, testutil.ValkeyImage, testcontainers.WithCmdArgs(args...))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(ctr)) })
	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)
	addr := endpoint{strings.TrimPrefix(uri, "redis://"), idgen.NewString()}
	plain := redis.NewClient(&redis.Options{Addr: addr.host})
	t.Cleanup(func() { require.NoError(t, plain.Close()) })
	grantConnector(t, plain, addr.password)
	if cluster {
		require.NoError(t, plain.ClusterAddSlotsRange(ctx, 0, cache.SlotCount-1).Err())
		require.Eventually(t, func() bool {
			info, err := plain.ClusterInfo(ctx).Result()
			return err == nil && strings.Contains(info, "cluster_state:ok")
		}, 15*time.Second, 50*time.Millisecond)
	}
	regular := newRedis(t, addr, cluster, nil)
	durable := newRedis(t, addr, cluster, nil)
	require.ErrorContains(t, regular.Get(ctx, "iot:other:denied").Err(), "NOPERM")
	return New(regular, durable, conf.DefaultConfig().Registry, clock.Real()), addr
}

type dialer func(context.Context, string, string) (net.Conn, error)

func newRedis(t *testing.T, addr endpoint, cluster bool, dial dialer) *cache.Client {
	t.Helper()
	return newRedisWithTimeout(t, addr, cluster, dial, 0)
}

func newRedisWithTimeout(t *testing.T, addr endpoint, cluster bool, dial dialer, timeout time.Duration) *cache.Client {
	t.Helper()
	var c redis.UniversalClient
	if cluster {
		c = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs: []string{addr.host}, Username: "connector", Password: addr.password, Dialer: dial, MaxRetries: 3, MaxRedirects: 5,
			ReadTimeout: timeout, WriteTimeout: timeout, DialTimeout: timeout, PoolTimeout: timeout,
			ContextTimeoutEnabled: timeout > 0,
			ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
				return []redis.ClusterSlot{{Start: 0, End: cache.SlotCount - 1, Nodes: []redis.ClusterNode{{Addr: addr.host}}}}, nil
			},
		})
	} else {
		c = redis.NewClient(&redis.Options{
			Addr: addr.host, Username: "connector", Password: addr.password, Dialer: dial, MaxRetries: 3,
			ReadTimeout: timeout, WriteTimeout: timeout, DialTimeout: timeout, PoolTimeout: timeout,
			ContextTimeoutEnabled: timeout > 0,
		})
	}
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return &cache.Client{UniversalClient: c}
}

func freshSession(t *testing.T) biz.Session {
	t.Helper()
	return biz.Session{
		Device: biz.Device{
			Key:      biz.Key{ProductKey: "p0123456", DeviceName: "d" + idgen.Compact(idgen.New())[16:]},
			TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(), Revision: 2,
		},
		ConnectTime: time.Now().UTC().Truncate(time.Millisecond), Node: "connector-1", MQTTVersion: "5",
	}
}

func claim(t *testing.T, r *Registry, s biz.Session) (biz.Session, biz.Claim) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, r.Index(ctx, s.Node, []biz.Key{s.Key}))
	c, err := r.Claim(ctx, s, r.Generation(s.Key))
	require.NoError(t, err)
	require.Equal(t, biz.Registered, c.Status)
	s.Epoch = c.Epoch
	return s, c
}

func testClaim(t *testing.T, r *Registry) {
	ctx := t.Context()
	s, c := claim(t, r, freshSession(t))
	require.Zero(t, c.PriorEpoch)
	require.Greater(t, s.Epoch, int64(1e15))
	require.Equal(t, int64(-1), int64(r.client.TTL(ctx, key(s.Key)).Val()))
	require.Greater(t, r.client.TTL(ctx, session.EpochKey(s.ProductKey, s.DeviceName)).Val(), 29*24*time.Hour)
	rows, err := r.LookupMany(ctx, []biz.Key{s.Key, freshSession(t).Key})
	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, []bool{rows[0].Found, rows[1].Found})
	require.Equal(t, s, rows[0].Session)
	require.Equal(t, s.ConnectionID(), r.client.HGet(ctx, key(s.Key), "conn").Val())

	next, c := claim(t, r, s)
	require.Greater(t, next.Epoch, s.Epoch)
	require.Equal(t, s.Epoch, c.PriorEpoch)
	require.Equal(t, s.Node, c.PriorNode)
	require.NoError(t, r.Release(ctx, s))
	require.True(t, r.client.SIsMember(ctx, session.NodeSessionsKey(s.Node), s.ClientID()).Val())
	mismatches, err := r.Mismatches(ctx, []biz.Session{s, next})
	require.NoError(t, err)
	require.Equal(t, []biz.Session{s}, mismatches)
	require.NoError(t, r.client.Del(ctx, key(s.Key)).Err())
	for _, tc := range []struct {
		s    *biz.Session
		want biz.Status
	}{
		{&s, biz.Superseded}, {&next, biz.Restored}, {&next, biz.Registered},
	} {
		state, err := r.Reconcile(ctx, *tc.s)
		require.NoError(t, err)
		require.Equal(t, tc.want, state)
	}
	next.Node = "connector-2"
	other, c := claim(t, r, next)
	require.Equal(t, s.Node, c.PriorNode)
	require.NoError(t, r.Release(ctx, s))
	require.False(t, r.client.SIsMember(ctx, session.NodeSessionsKey(s.Node), s.ClientID()).Val())
	rows, err = r.LookupMany(ctx, []biz.Key{s.Key})
	require.NoError(t, err)
	require.Equal(t, other, rows[0].Session)
	require.NoError(t, r.Release(ctx, other))
	require.Zero(t, r.client.Exists(ctx, key(s.Key)).Val())
}

func testWatermark(t *testing.T, r *Registry) {
	ctx := t.Context()
	s, _ := claim(t, r, freshSession(t))
	d := s.Device
	d.Revision = 1<<54 + 3
	actual, found, err := r.Watermark(ctx, d)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, s.Epoch, actual.Epoch)
	d.Revision--
	_, _, err = r.Watermark(ctx, d)
	require.NoError(t, err)
	wm := watermarkKey(d)
	require.Greater(t, r.client.TTL(ctx, wm).Val(), 7*24*time.Hour)
	old := r.Generation(s.Key)
	c, err := r.Claim(ctx, s, old)
	require.NoError(t, err)
	require.Equal(t, biz.Revoked, c.Status)
	require.Equal(t, d.Revision+1, c.Watermark)
	require.NoError(t, r.client.Del(ctx, key(s.Key)).Err())
	status, err := r.Reconcile(ctx, s)
	require.NoError(t, err)
	require.Equal(t, biz.Revoked, status)
	lowered, err := r.LowerWatermark(ctx, s.Device, c.Watermark-1)
	require.NoError(t, err)
	require.False(t, lowered)
	lowered, err = r.LowerWatermark(ctx, s.Device, c.Watermark)
	require.NoError(t, err)
	require.True(t, lowered)
	require.NotEqual(t, old.Token, r.Generation(s.Key).Token)
	c, err = r.Claim(ctx, s, old)
	require.NoError(t, err)
	require.Equal(t, biz.Stale, c.Status)
	s, _ = claim(t, r, s)

	other := s
	other.DeviceID = idgen.New()
	other.Revision = 1
	other, _ = claim(t, r, other)
	_, found, err = r.Watermark(ctx, d)
	require.NoError(t, err)
	require.False(t, found)
	old = r.Generation(s.Key)
	slot := cache.Slot(key(s.Key))
	require.Equal(t, slot, cache.Slot(wm))
	require.Equal(t, slot, cache.Slot(generationKey(slot)))
	require.NoError(t, r.client.Del(ctx, generationKey(slot)).Err())
	c, err = r.Claim(ctx, s, old)
	require.NoError(t, err)
	require.Equal(t, biz.Stale, c.Status)
	require.NotEqual(t, old.Token, r.Generation(s.Key).Token)
	old = r.Generation(s.Key)
	require.NoError(t, r.LoadGenerations(ctx))
	require.Equal(t, old.Token, r.Generation(s.Key).Token)

	// 最后一批发现损坏时，不得提前切换首批的本机代号。
	before := r.generation[0].Load()
	require.NoError(t, r.client.Set(ctx, generationKey(0), idgen.Compact(idgen.New()), 0).Err())
	require.NoError(t, r.client.Set(ctx, generationKey(cache.SlotCount-1), "broken", 0).Err())
	require.ErrorContains(t, r.LoadGenerations(ctx), "代标记无效")
	require.Same(t, before, r.generation[0].Load())
	require.NoError(t, r.ResetGenerations(ctx))
	require.NotEqual(t, before.Token, r.generation[0].Load().Token)
	require.NotEqual(t, old.Token, r.Generation(s.Key).Token)
	require.NoError(t, r.Release(ctx, other))
}

func testLease(t *testing.T, r *Registry) {
	ctx := t.Context()
	started := time.Now()
	node := "node-2"
	issued, err := r.Renew(ctx, node, started, 0, 15*time.Second)
	require.NoError(t, err)
	require.Positive(t, issued)
	nodes, err := r.Nodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{node}, nodes)
	marked, err := r.Tombstone(ctx, node)
	require.NoError(t, err)
	require.False(t, marked)
	leases, err := r.Observe(ctx)
	require.NoError(t, err)
	require.True(t, leases[0].Alive)
	require.NoError(t, r.Retire(ctx, node))
	require.Zero(t, r.client.Exists(ctx, leaseKey(node)).Val())
	require.Empty(t, r.client.ZRange(ctx, session.NodeIndexKey(), 0, -1).Val())
	next, err := r.Renew(ctx, node, started, issued, 15*time.Second)
	require.NoError(t, err)
	require.GreaterOrEqual(t, next, issued)
	require.NoError(t, r.client.Del(ctx, leaseKey(node)).Err())
	leases, err = r.Observe(ctx)
	require.NoError(t, err)
	require.False(t, leases[0].Alive)
	marked, err = r.Tombstone(ctx, node)
	require.NoError(t, err)
	require.True(t, marked)
	issued, err = r.Renew(ctx, node, started, next, 15*time.Second)
	require.NoError(t, err)
	require.Zero(t, issued)
	leases, err = r.Observe(ctx)
	require.NoError(t, err)
	require.True(t, leases[0].Reaped)
	k := freshSession(t).Key
	require.NoError(t, r.Index(ctx, node, []biz.Key{k}))
	require.NoError(t, r.Retire(ctx, node))
	require.Equal(t, []string{node}, r.client.ZRange(ctx, session.NodeIndexKey(), 0, -1).Val())
	members, cursor, err := r.Scan(ctx, node, 0)
	require.NoError(t, err)
	require.Zero(t, cursor)
	require.Equal(t, []string{k.ClientID()}, members)
	remaining, err := r.FinishReaping(ctx, node)
	require.NoError(t, err)
	require.Equal(t, int64(1), remaining)
	require.NoError(t, r.Unindex(ctx, node, k.ClientID()))
	remaining, err = r.FinishReaping(ctx, node)
	require.NoError(t, err)
	require.Zero(t, remaining)
	require.Equal(t, "reaped", r.client.Get(ctx, leaseKey(node)).Val())
	require.Empty(t, r.client.ZRange(ctx, session.NodeIndexKey(), 0, -1).Val())
}

func testTenant(t *testing.T, r *Registry) {
	ctx := t.Context()
	synced, err := r.LastSync(ctx)
	require.NoError(t, err)
	require.True(t, synced.IsZero())
	one := biz.Tenant{ID: idgen.New(), Enabled: true, Version: 1}
	two := biz.Tenant{ID: idgen.New(), Version: 1 << 54}
	merged, err := r.MergeTenants(ctx, []biz.Tenant{one, two}, 1000)
	require.NoError(t, err)
	require.Equal(t, biz.Applied, merged[0].Result)
	require.Equal(t, biz.RejectedJump, merged[1].Result)
	_, known, err := r.Tenant(ctx, one.ID)
	require.NoError(t, err)
	require.False(t, known)
	merged, err = r.MergeTenants(ctx, []biz.Tenant{one, two}, 0)
	require.NoError(t, err)
	require.Equal(t, biz.Older, merged[0].Result)
	require.Equal(t, biz.Applied, merged[1].Result)
	now := time.Now().Truncate(time.Millisecond).UTC()
	require.NoError(t, r.MarkSynced(ctx, now))
	synced, err = r.LastSync(ctx)
	require.NoError(t, err)
	require.Equal(t, now, synced)
	two.Enabled = true
	two.Version++
	merged, err = r.MergeTenants(ctx, []biz.Tenant{two}, 1)
	require.NoError(t, err)
	require.Equal(t, biz.Applied, merged[0].Result)
	actual, known, err := r.Tenant(ctx, two.ID)
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, two, actual)
	two.Version += 2
	merged, err = r.MergeTenants(ctx, []biz.Tenant{two}, 1)
	require.NoError(t, err)
	require.Equal(t, biz.RejectedJump, merged[0].Result)
	require.Equal(t, actual, merged[0].Tenant)
	cfg := r.cfg
	cfg.WaitReplicas = 1
	cfg.WaitAOFTimeout = 150 * time.Millisecond
	isolated := New(r.client, r.durable, cfg, r.clock)
	require.ErrorIs(t, isolated.MarkSynced(ctx, now), ErrDurability)
}

// 读取首个应答后才向 go-redis 报出断链，确保检测的是已执行的命令。
type loseReply struct {
	net.Conn
	target  *atomic.Pointer[replyTarget]
	pending atomic.Bool
}

type replyTarget struct {
	match    []byte
	attempts atomic.Int32
}

func (c *loseReply) Write(p []byte) (int, error) {
	target := c.target.Load()
	if target != nil && bytes.Contains(p, target.match) && target.attempts.Add(1) == 1 {
		c.pending.Store(true)
	}
	return c.Conn.Write(p)
}

func (c *loseReply) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.pending.Swap(false) {
		if err := c.Close(); err != nil {
			return 0, err
		}
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

func testUnknown(t *testing.T, r *Registry, addr endpoint, cluster bool) {
	var target atomic.Pointer[replyTarget]
	fault := newRedis(t, addr, cluster, func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := new(net.Dialer).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &loseReply{Conn: conn, target: &target}, nil
	})
	cfg := r.cfg
	cfg.OpTimeout = 5 * time.Second
	other := New(fault, r.durable, cfg, r.clock)
	ctx := t.Context()
	lose := func(name, match string, run func() error) {
		t.Helper()
		current := &replyTarget{match: []byte(match)}
		target.Store(current)
		err := run()
		target.Store(nil)
		assert.Equal(t, int32(1), current.attempts.Load(), name)
		assert.True(t, errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed), "%s: %v", name, err)
	}
	s := freshSession(t)
	s.Node = "unknown"
	var issued int64
	renew := func() (err error) {
		issued, err = other.Renew(ctx, s.Node, s.ConnectTime, 0, time.Minute)
		return err
	}
	lose("renew", renewScript, renew)
	require.Zero(t, issued)
	require.Equal(t, int64(1), r.client.Exists(ctx, leaseKey(s.Node)).Val())
	// 租约已经确认而索引结果未知时，仍返回本次签发时刻。丢失的应答不影响下一次续租。
	lose("node-index", "\r\nzadd\r\n", renew)
	require.Positive(t, issued)
	require.NoError(t, r.client.ZScore(ctx, session.NodeIndexKey(), s.Node).Err())
	next, err := r.Renew(ctx, s.Node, s.ConnectTime, issued, time.Minute)
	require.NoError(t, err)
	require.GreaterOrEqual(t, next, issued)
	lose("index", "\r\nsadd\r\n", func() error { return other.Index(ctx, s.Node, []biz.Key{s.Key}) })
	require.True(t, r.client.SIsMember(ctx, session.NodeSessionsKey(s.Node), s.ClientID()).Val())
	lose("claim", claimScript, func() error {
		_, err := other.Claim(ctx, s, r.Generation(s.Key))
		return err
	})
	rows, err := r.LookupMany(ctx, []biz.Key{s.Key})
	require.NoError(t, err)
	require.True(t, rows[0].Found)
	s = rows[0].Session
	require.NoError(t, r.client.Del(ctx, key(s.Key)).Err())
	lose("reconcile", reconcileScript, func() error {
		_, err := other.Reconcile(ctx, s)
		return err
	})
	require.Equal(t, s.ConnectionID(), r.client.HGet(ctx, key(s.Key), "conn").Val())
	lose("release", releaseScript, func() error { return other.Release(ctx, s) })
	require.ErrorIs(t, r.client.HGet(ctx, key(s.Key), "conn").Err(), redis.Nil)
	require.True(t, r.client.SIsMember(ctx, session.NodeSessionsKey(s.Node), s.ClientID()).Val())
	lose("unindex", "\r\nsrem\r\n", func() error { return other.Release(ctx, s) })
	present, err := r.client.SIsMember(ctx, session.NodeSessionsKey(s.Node), s.ClientID()).Result()
	require.NoError(t, err)
	require.False(t, present)
	require.NoError(t, r.Retire(ctx, s.Node))
}
