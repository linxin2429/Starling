//go:build integration

package registry

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// 在驱动写出登记命令时拦住字节，等另一条连接完成回收后再交给 Valkey。
type delayedClaim struct {
	net.Conn
	block func() error
}

func (c *delayedClaim) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(claimScript)) {
		if err := c.block(); err != nil {
			return 0, err
		}
	}
	return c.Conn.Write(p)
}

// 复现 ADR-0072 的故障顺序，记录当前是否还会回写。通过仅说明观测有效，不等于已阻断回写。
func testLateClaim(t *testing.T, fixture *Registry, addr endpoint, cluster bool) {
	// 故意阻塞写入期间还要等租约到期并完成回收，控制端和注入端都用本用例独立的超时。
	cfg := fixture.cfg
	cfg.OpTimeout = 15 * time.Second
	control := newRedisWithTimeout(t, addr, cluster, nil, cfg.OpTimeout)
	r := New(control, control, cfg, fixture.clock)
	ctx, cancel := context.WithTimeout(t.Context(), cfg.OpTimeout)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	entered, resume := make(chan struct{}), make(chan struct{})
	signal := sync.OnceFunc(func() { close(entered) })
	block := func() error {
		signal()
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	client := newRedisWithTimeout(t, addr, cluster, func(ctx context.Context, network, address string) (net.Conn, error) {
		dial := net.Dialer{Timeout: cfg.OpTimeout}
		conn, err := dial.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &delayedClaim{Conn: conn, block: block}, nil
	}, cfg.OpTimeout)
	require.NoError(t, control.Ping(ctx).Err())
	require.NoError(t, client.Ping(ctx).Err())
	other := New(client, control, cfg, fixture.clock)
	s := freshSession(t)
	s.Node = "late-claim"
	generation := fixture.Generation(s.Key)
	require.NotEmpty(t, generation.Token)
	ok, err := r.Renew(ctx, s.Node, s.ConnectTime, 2*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, r.Index(ctx, s.Node, []biz.Key{s.Key}))
	var result biz.Claim
	var claimErr error
	wg.Go(func() { result, claimErr = other.Claim(ctx, s, generation) })
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Equal(t, int64(1), r.client.Exists(ctx, leaseKey(s.Node)).Val())
	waitMissingLease(t, r, s.Node)
	reapEmptyEntry(t, r, s)
	close(resume)
	wg.Wait()
	require.NoError(t, claimErr)
	require.NotEmpty(t, result.Status)
	rows, err := r.LookupMany(ctx, []biz.Key{s.Key})
	require.NoError(t, err)
	require.Equal(t, result.Status == biz.Registered, rows[0].Found)
	if rows[0].Found {
		require.Equal(t, result.Epoch, rows[0].Session.Epoch)
		require.Equal(t, s.Node, rows[0].Session.Node)
	}
	require.ErrorIs(t, r.client.ZScore(ctx, session.NodeIndexKey(), s.Node).Err(), redis.Nil)
	exists, err := r.client.SIsMember(ctx, session.NodeSessionsKey(s.Node), s.ClientID()).Result()
	require.NoError(t, err)
	require.False(t, exists)
	require.Equal(t, "reaped", r.client.Get(ctx, leaseKey(s.Node)).Val())
	t.Logf("回收后无索引的迟到会话残留=%t", rows[0].Found)
	probeTombstoneExpiry(t, r, s)
}

func waitMissingLease(t *testing.T, r *Registry, node string) {
	t.Helper()
	ctx := t.Context()
	require.Eventually(t, func() bool {
		return errors.Is(r.client.Get(ctx, leaseKey(node)).Err(), redis.Nil)
	}, 5*time.Second, 25*time.Millisecond)
}

// 仅缩短测试墓碑的 TTL，不模拟实例已暂停 24 h。
func probeTombstoneExpiry(t *testing.T, r *Registry, s biz.Session) {
	t.Helper()
	ctx := t.Context()
	ok, err := r.Renew(ctx, s.Node, s.ConnectTime, 15*time.Second)
	require.NoError(t, err)
	require.False(t, ok)
	require.Greater(t, r.client.TTL(ctx, leaseKey(s.Node)).Val(), 23*time.Hour)
	ok, err = r.client.PExpire(ctx, leaseKey(s.Node), time.Millisecond).Result()
	require.NoError(t, err)
	require.True(t, ok)
	waitMissingLease(t, r, s.Node)
	ok, err = r.Renew(ctx, s.Node, s.ConnectTime, 15*time.Second)
	require.NoError(t, err)
	t.Logf("墓碑过期后原 ID 续约成功=%t", ok)
}

func reapEmptyEntry(t *testing.T, r *Registry, s biz.Session) {
	t.Helper()
	ctx := t.Context()
	marked, err := r.Tombstone(ctx, s.Node)
	require.NoError(t, err)
	require.True(t, marked)
	rows, err := r.LookupMany(ctx, []biz.Key{s.Key})
	require.NoError(t, err)
	require.False(t, rows[0].Found)
	_, err = r.ReleaseReaped(ctx, s.Node, nil, []biz.Key{s.Key})
	require.NoError(t, err)
	n, err := r.FinishReaping(ctx, s.Node)
	require.NoError(t, err)
	require.Zero(t, n)
}
