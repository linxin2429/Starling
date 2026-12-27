//go:build integration

package data_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcvalkey "github.com/testcontainers/testcontainers-go/modules/valkey"

	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// 包级共享的 Valkey 容器（TEST-26）：开启 AOF（WAITAOF 的前提），每个测试使用独立的逻辑库，键名固定不需要前缀隔离。
var (
	valkey *pkgtestutil.Valkey
	nextDB atomic.Int32
)

func TestMain(m *testing.M) { os.Exit(runMain(m)) }

func runMain(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var err error
	if valkey, err = pkgtestutil.StartValkey(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = valkey.Terminate() }()
	if err := enableAOF(ctx, valkey); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// enableAOF 开启 appendonly 并等待首次 AOF 重写完成。
func enableAOF(ctx context.Context, v *pkgtestutil.Valkey) error {
	c := redis.NewClient(&redis.Options{Addr: v.Addr, Password: v.Password})
	defer func() { _ = c.Close() }()
	if err := c.ConfigSet(ctx, "appendonly", "yes").Err(); err != nil {
		return fmt.Errorf("开启 AOF: %w", err)
	}
	for {
		info, err := c.Info(ctx, "persistence").Result()
		if err != nil {
			return err
		}
		if strings.Contains(info, "aof_enabled:1") && strings.Contains(info, "aof_rewrite_in_progress:0") &&
			!strings.Contains(info, "aof_rewrite_scheduled:1") {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond): // 等待容器内的 AOF 重写（TestMain 中的外部进程，非被测逻辑）
		}
	}
}

// storeEnv 是一个测试独占逻辑库上的状态表。
type storeEnv struct {
	rdb   *redis.Client
	store *data.StateStore
	reg   *prometheus.Registry
}

// newStore 在同一逻辑库上创建两个客户端，与生产的划分一致：请求路径读超时 200ms，状态写入读超时 200ms + waitaof_timeout。
// storeEnv.rdb 是请求路径客户端，也供用例直接读写。
func newStore(t *testing.T, replicas int, waitaof time.Duration) *storeEnv {
	t.Helper()
	db := int(nextDB.Add(1))
	require.Less(t, db, 16, "逻辑库不足")
	rdb := redis.NewClient(&redis.Options{
		Addr: valkey.Addr, Password: valkey.Password, DB: db, ReadTimeout: 200 * time.Millisecond,
	})
	wrdb := redis.NewClient(&redis.Options{
		Addr: valkey.Addr, Password: valkey.Password, DB: db, ReadTimeout: 200*time.Millisecond + waitaof,
	})
	t.Cleanup(func() {
		_ = rdb.Close()
		_ = wrdb.Close()
	})
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	store, err := data.NewStateStore(rdb, wrdb, m, data.StateStoreConfig{DurableReplicas: replicas, WAITAOFTimeout: waitaof})
	require.NoError(t, err)
	return &storeEnv{rdb: rdb, store: store, reg: reg}
}

// counter 返回计数器在给定标签下的值。
func counter(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
	next:
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if labels[lp.GetName()] != lp.GetValue() {
					continue next
				}
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

var (
	tenantA = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a1")
	tenantB = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a2")
	user1   = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000b1")
	sess1   = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000c1")
	sess2   = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000c2")
)

func TestStateKeys(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "iot:apigw:{rev}:sid:"+idgen.Compact(tenantA)+":"+idgen.Compact(sess1), data.SessionKey(tenantA, sess1))
	assert.Equal(t, "iot:apigw:{rev}:uv:"+idgen.Compact(tenantA)+":"+idgen.Compact(user1),
		data.UserVersionKey(tenantA, user1))
	assert.False(t, strings.Contains(data.KeyTenantStates, "{"), "封禁哈希的标记与条目同键，不依赖 hash tag")

	// 吊销条目与纪元由 Valkey 计算的 slot 相同（ADR-0031 约定 1、6）：cluster-enabled 的实例不分配 slot、不组集群也能执行
	// CLUSTER KEYSLOT；会话与 uv 条目取不同租户，说明租户段不影响 slot
	ctx := context.Background()
	ctr, err := tcvalkey.Run(ctx, pkgtestutil.ValkeyImage, testcontainers.WithCmdArgs("--cluster-enabled", "yes"))
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(ctr) })
	require.NoError(t, err)
	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)
	rdb := redis.NewClient(&redis.Options{Addr: strings.TrimPrefix(uri, "redis://")})
	t.Cleanup(func() { _ = rdb.Close() })
	epochSlot, err := rdb.ClusterKeySlot(ctx, data.KeyEpoch).Result()
	require.NoError(t, err)
	for _, k := range []string{data.SessionKey(tenantA, sess1), data.UserVersionKey(tenantB, user1)} {
		slot, err := rdb.ClusterKeySlot(ctx, k).Result()
		require.NoError(t, err)
		assert.Equal(t, epochSlot, slot, k)
	}
}

func TestStateStoreReadEmpty(t *testing.T) {
	t.Parallel()
	e := newStore(t, 0, 1500*time.Millisecond)
	snap, err := e.store.ReadState(context.Background(), biz.StateQuery{
		Session: &biz.SessionRef{TenantID: tenantA, SessionID: sess1, UserID: user1}, Epoch: true,
		Tenants: []uuid.UUID{tenantA, tenantB},
	})
	require.NoError(t, err)
	assert.False(t, snap.SessionRevoked)
	assert.Zero(t, snap.MinUserVersion)
	assert.False(t, snap.EpochPresent)
	assert.False(t, snap.Synced)
	assert.Empty(t, snap.Tenants)
	ctx := t.Context()
	synced, err := e.store.TenantSyncedAt(ctx)
	require.NoError(t, err)
	assert.True(t, synced.IsZero())
	require.NoError(t, e.rdb.HSet(ctx, data.KeyTenantStates, "_synced", 123456).Err())
	synced, err = e.store.TenantSyncedAt(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(123456), synced.UnixMilli())
	require.NoError(t, e.rdb.HSet(ctx, data.KeyTenantStates, "_synced", "invalid").Err())
	_, err = e.store.TenantSyncedAt(ctx)
	assert.ErrorIs(t, err, biz.ErrStateUnavailable)
}

func TestStateStoreEpoch(t *testing.T) {
	t.Parallel()
	e := newStore(t, 0, 1500*time.Millisecond)
	ctx := context.Background()
	first, created, err := e.store.InitEpoch(ctx)
	require.NoError(t, err)
	assert.True(t, created)
	assert.WithinDuration(t, time.Now(), first, time.Minute, "值取自 Valkey TIME")
	again, created, err := e.store.InitEpoch(ctx)
	require.NoError(t, err)
	assert.False(t, created, "SET NX：已存在时不覆盖")
	assert.Equal(t, first, again)

	reset, err := e.store.ResetEpoch(ctx)
	require.NoError(t, err)
	assert.False(t, reset.Before(first), "覆盖写入取新的 TIME")
	snap, err := e.store.ReadState(ctx, biz.StateQuery{Epoch: true})
	require.NoError(t, err)
	assert.True(t, snap.EpochPresent)
	assert.Equal(t, reset, snap.Epoch)
	ttl, err := e.rdb.PTTL(ctx, data.KeyEpoch).Result()
	require.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl, "纪元没有 TTL")
}

func TestStateStoreRevocation(t *testing.T) {
	t.Parallel()
	e := newStore(t, 0, 1500*time.Millisecond)
	ctx := context.Background()
	ttl := 20 * time.Minute
	require.NoError(t, e.store.ApplyRevocation(ctx, biz.Revocation{
		TenantID: tenantA, UserID: user1, SessionIDs: []uuid.UUID{sess1, sess2},
	}, ttl))
	for _, uv := range []int64{5, 3} {
		require.NoError(t, e.store.ApplyRevocation(ctx, biz.Revocation{
			TenantID: tenantA, UserID: user1, RefreshAllowed: true, MinUserVersion: uv,
		}, ttl))
	}
	q := biz.StateQuery{Session: &biz.SessionRef{TenantID: tenantA, SessionID: sess2, UserID: user1}}
	snap, err := e.store.ReadState(ctx, q)
	require.NoError(t, err)
	assert.True(t, snap.SessionRevoked)
	assert.Equal(t, int64(5), snap.MinUserVersion, "uv 取最大值，较小的值不回退")
	for _, k := range []string{data.SessionKey(tenantA, sess1), data.UserVersionKey(tenantA, user1)} {
		pttl, err := e.rdb.PTTL(ctx, k).Result()
		require.NoError(t, err)
		assert.InDelta(t, ttl.Seconds(), pttl.Seconds(), 5, k)
	}
	// 其他租户的同一会话 ID 不受影响（键带租户）
	snap, err = e.store.ReadState(ctx, biz.StateQuery{
		Session: &biz.SessionRef{TenantID: tenantB, SessionID: sess1, UserID: user1},
	})
	require.NoError(t, err)
	assert.False(t, snap.SessionRevoked)
	assert.Zero(t, snap.MinUserVersion)
}

func TestStateStoreTenantMerge(t *testing.T) {
	t.Parallel()
	e := newStore(t, 0, 1500*time.Millisecond)
	ctx := context.Background()
	rec := func(id uuid.UUID, s biz.TenantStatus, v int64) biz.TenantRecord {
		return biz.TenantRecord{TenantID: id, Entry: biz.TenantEntry{Status: s, Version: v}}
	}
	steps := []struct {
		rec  biz.TenantRecord
		want biz.MergeResult
	}{
		{rec(tenantA, biz.TenantActive, 1001), biz.MergeRejectedJump}, // 无条目时以 0 为基准
		{rec(tenantA, biz.TenantActive, 1000), biz.MergeApplied},
		{rec(tenantA, biz.TenantDisabled, 1000), biz.MergeStale},
		{rec(tenantA, biz.TenantDisabled, 999), biz.MergeStale},
		{rec(tenantA, biz.TenantDisabled, 2000), biz.MergeApplied}, // 等于上限
		{rec(tenantA, biz.TenantActive, 3001), biz.MergeRejectedJump},
	}
	for i, s := range steps {
		got, err := e.store.MergeEvent(ctx, s.rec, 1000)
		require.NoError(t, err, i)
		assert.Equal(t, s.want, got, i)
	}
	// 全量结果不设跳变上限
	require.NoError(t, e.store.MergeRebuildPage(ctx, []biz.TenantRecord{
		rec(tenantA, biz.TenantActive, 9000), rec(tenantB, biz.TenantDisabled, 7),
	}))
	snap, err := e.store.ReadState(ctx, biz.StateQuery{Tenants: []uuid.UUID{tenantA, tenantB, sess1}})
	require.NoError(t, err)
	assert.Equal(t, map[uuid.UUID]biz.TenantEntry{
		tenantA: {Status: biz.TenantActive, Version: 9000}, tenantB: {Status: biz.TenantDisabled, Version: 7},
	}, snap.Tenants)
	assert.False(t, snap.Synced, "合并不写 _synced")
}

func TestStateStoreRebuildGeneration(t *testing.T) {
	t.Parallel()
	e := newStore(t, 0, 1500*time.Millisecond)
	ctx := context.Background()
	g1, err := e.store.BeginRebuild(ctx)
	require.NoError(t, err)
	g2, err := e.store.BeginRebuild(ctx)
	require.NoError(t, err)
	assert.Equal(t, g1, g2, "并发重建共用 _gen")
	done, err := e.store.FinishRebuild(ctx, g1)
	require.NoError(t, err)
	assert.True(t, done)
	snap, err := e.store.ReadState(ctx, biz.StateQuery{})
	require.NoError(t, err)
	assert.True(t, snap.Synced)
	done, err = e.store.FinishRebuild(ctx, g2)
	require.NoError(t, err)
	assert.True(t, done, "第二个副本的重建同样完成")

	// 中途丢失：哈希被删除后 _gen 随之消失，开始于丢失之前的重建不能标记完成
	g3, err := e.store.BeginRebuild(ctx)
	require.NoError(t, err)
	require.NoError(t, e.rdb.Del(ctx, data.KeyTenantStates).Err())
	done, err = e.store.FinishRebuild(ctx, g3)
	require.NoError(t, err)
	assert.False(t, done)
	snap, err = e.store.ReadState(ctx, biz.StateQuery{})
	require.NoError(t, err)
	assert.False(t, snap.Synced)

	// 缺口时删除 _synced 与 _gen
	g4, err := e.store.BeginRebuild(ctx)
	require.NoError(t, err)
	assert.NotEqual(t, g3, g4)
	done, err = e.store.FinishRebuild(ctx, g4)
	require.NoError(t, err)
	require.True(t, done)
	require.NoError(t, e.store.Invalidate(ctx))
	fields, err := e.rdb.HKeys(ctx, data.KeyTenantStates).Result()
	require.NoError(t, err)
	assert.NotContains(t, fields, "_synced")
	assert.NotContains(t, fields, "_gen")
	done, err = e.store.FinishRebuild(ctx, g4)
	require.NoError(t, err)
	assert.False(t, done, "失效之前开始的重建不能标记完成")
}

func TestStateStoreMalformedEntry(t *testing.T) {
	t.Parallel()
	e := newStore(t, 0, 1500*time.Millisecond)
	ctx := context.Background()
	require.NoError(t, e.rdb.HSet(ctx, data.KeyTenantStates, idgen.Compact(tenantA), "x").Err())
	_, err := e.store.ReadState(ctx, biz.StateQuery{Tenants: []uuid.UUID{tenantA}})
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.NoError(t, e.rdb.HSet(ctx, data.KeyTenantStates, idgen.Compact(tenantA), "9:1").Err())
	_, err = e.store.ReadState(ctx, biz.StateQuery{Tenants: []uuid.UUID{tenantA}})
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.NoError(t, e.rdb.Set(ctx, data.KeyEpoch, "abc", 0).Err())
	_, err = e.store.ReadState(ctx, biz.StateQuery{Epoch: true})
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	assert.Equal(t, float64(3), counter(t, e.reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "read"}))
}

func TestStateStoreWAITAOFInsufficient(t *testing.T) {
	t.Parallel()
	// 要求 1 个副本落盘而实例没有副本：计数不足，不确认（fail closed）。
	// WAITAOF 阻塞 1100ms，超过请求路径客户端 200ms 的读超时：得到计数不足而不是 i/o 超时，证明写入与 WAITAOF 走写入客户端。
	e := newStore(t, 1, 1100*time.Millisecond)
	ctx := context.Background()
	err := e.store.ApplyRevocation(ctx, biz.Revocation{
		TenantID: tenantA, UserID: user1, SessionIDs: []uuid.UUID{sess1},
	}, time.Minute)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.ErrorIs(t, err, data.ErrDurabilityInsufficient)
	_, err = e.store.ResetEpoch(ctx)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.ErrorIs(t, err, data.ErrDurabilityInsufficient)
	_, err = e.store.MergeEvent(ctx, biz.TenantRecord{TenantID: tenantA, Entry: biz.TenantEntry{
		Status: biz.TenantActive, Version: 1,
	}}, 10)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.ErrorIs(t, err, data.ErrDurabilityInsufficient)
	err = e.store.Invalidate(ctx)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.ErrorIs(t, err, data.ErrDurabilityInsufficient)
	assert.Equal(t, float64(4), counter(t, e.reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "write"}))
}

func TestStateStoreAppendOnlyDisabled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	v, err := pkgtestutil.StartValkey(ctx) // 默认 appendonly no
	require.NoError(t, err)
	t.Cleanup(func() { _ = v.Terminate() })
	rdb := v.NewClient(t)
	m, err := data.NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	store, err := data.NewStateStore(rdb, rdb, m, data.StateStoreConfig{WAITAOFTimeout: time.Second})
	require.NoError(t, err)
	err = store.ApplyRevocation(ctx, biz.Revocation{TenantID: tenantA, UserID: user1, SessionIDs: []uuid.UUID{sess1}},
		time.Minute)
	require.ErrorIs(t, err, biz.ErrStateUnavailable, "appendonly 关闭时 WAITAOF 报错，消费者不确认")
	assert.Contains(t, strings.ToLower(err.Error()), "appendonly")
}

func TestStateStoreUnavailable(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 取一个已关闭的端口
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	store, err := data.NewStateStore(rdb, rdb, m, data.StateStoreConfig{WAITAOFTimeout: time.Second})
	require.NoError(t, err)
	ctx := context.Background()
	start := time.Now()
	_, err = store.ReadState(ctx, biz.StateQuery{Epoch: true})
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	assert.Less(t, time.Since(start), time.Second, "单次调用由 200ms 上限截断")
	_, _, err = store.InitEpoch(ctx)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	_, err = store.BeginRebuild(ctx)
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	require.ErrorIs(t, store.MergeRebuildPage(ctx, []biz.TenantRecord{{TenantID: tenantA}}), biz.ErrStateUnavailable)
	_, err = store.FinishRebuild(ctx, "g")
	require.ErrorIs(t, err, biz.ErrStateUnavailable)
	assert.Equal(t, float64(1), counter(t, reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "read"}))
	assert.Equal(t, float64(4), counter(t, reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "write"}))
}
