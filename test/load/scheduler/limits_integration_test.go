//go:build integration

package scheduler

import (
	"context"
	"fmt"
	"hash/fnv"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/integration/scheduler/testutil"
)

// TestShardThroughput 用登记接口填入同一分片同时到期的定时器，按最后一次 PubAck 的时刻计算吞吐。
func TestShardThroughput(t *testing.T) {
	requireLoad(t)
	f := suite.NewLoadCluster(t)
	node := f.Start(t, "a", true)
	ctx := t.Context()
	require.Eventually(t, func() bool { return f.Balanced(ctx, map[string]int{"a": 16}) }, 20*time.Second, 100*time.Millisecond)
	const count = 20000
	id := idgen.New()
	keys := shardKeys(id, count)
	deadline := time.Now().Add(8 * time.Second).Truncate(time.Microsecond)
	want := make(map[string]bool, count)
	for offset := 0; offset < count; offset += 500 {
		items := make([]*schedulerv1.TimerSpec, 500)
		for i := range items {
			items[i] = &schedulerv1.TimerSpec{
				TenantId: id.String(), Kind: "burst", Key: keys[i+offset],
				FireTime: timestamppb.New(deadline), Payload: make([]byte, 300),
			}
		}
		res, err := node.API.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: items})
		require.NoError(t, err)
		for _, r := range res.GetResults() {
			want[r.GetFireId()] = true
		}
	}
	require.Equal(t, count, len(want))
	require.True(t, time.Now().Before(deadline), "登记没有在触发时间前完成，不能用于测量吞吐")
	_ = collect(t, f, "burst", want)
	var ended time.Time
	require.Eventually(t, func() bool {
		var n int
		var ts time.Time
		err := f.Admin.QueryRow(ctx, `SELECT count(*),max(ended_at) FROM timer WHERE kind='burst' AND state='fired' AND shard=0`).Scan(&n, &ts)
		if err == nil && n == count {
			ended = ts
			return true
		}
		return false
	}, 5*time.Second, 100*time.Millisecond)
	elapsed := ended.Sub(deadline)
	require.Positive(t, elapsed)
	rate := float64(count) / elapsed.Seconds()
	t.Logf("单分片 %d 条同时到期，从计划到期到最后一次确认耗时 %s，%.0f 条/秒", count, elapsed, rate)
	require.GreaterOrEqual(t, rate, 5000.)
}

// shardKeys 独立按设计文档第 8.2 节选择映射到分片 0 的业务键，再由数据库检查结果。
func shardKeys(tenant uuid.UUID, count int) []string {
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count; i++ {
		key := strconv.Itoa(i)
		h := fnv.New64a()
		_, _ = h.Write([]byte("processor\x00"))
		_, _ = h.Write(tenant[:])
		_, _ = h.Write([]byte("\x00burst\x00" + key))
		x := h.Sum64()
		if (x^(x>>32))%16 == 0 {
			keys = append(keys, key)
		}
	}
	return keys
}

// TestDefaultQuota 以 4 个真实进程测试不同计数时刻和不均匀路由下的默认配额。
func TestDefaultQuota(t *testing.T) {
	requireLoad(t)
	f := suite.NewLoadCluster(t)
	tenant := idgen.NewString()
	ctx := t.Context()
	const initial = 995000
	const limit = 1000000
	_, err := f.Admin.Exec(ctx, `
 INSERT INTO timer (id,tenant_id,owner,kind,timer_key,shard,version,state,fire_id,fire_at,scheduled_at,created_by,updated_by)
 SELECT gen_random_uuid(),$1,'processor','quota','seed-'||n,n%16,1,'pending',gen_random_uuid(),
        now()+interval '1 day',now(),'system:processor','system:processor'
 FROM generate_series(1,$2::int) AS g(n)`, tenant, initial)
	require.NoError(t, err)
	_, err = f.Admin.Exec(ctx, "VACUUM (ANALYZE) timer")
	require.NoError(t, err)
	nodes := make([]*testutil.Node, 4)
	for i := range nodes {
		nodes[i] = f.Start(t, fmt.Sprintf("n%d", i), true)
	}
	require.Eventually(t, func() bool {
		return f.Balanced(ctx, map[string]int{"n0": 4, "n1": 4, "n2": 4, "n3": 4})
	}, 35*time.Second, 200*time.Millisecond)
	var refused atomic.Int64
	for i, n := range nodes {
		start := time.Now()
		require.NoError(t, requestQuota(ctx, n, tenant, i, &refused))
		t.Logf("副本 %d 首次数 99.5 万条并登记耗时 %s", i, time.Since(start))
	}
	const samples = 12 * peakRate / perCall
	g, callsCtx := errgroup.WithContext(ctx)
	g.SetLimit(32)
	start := time.Now()
	for i := range samples {
		due := start.Add(time.Second * time.Duration(i*perCall) / peakRate)
		if d := time.Until(due); d > 0 {
			select {
			case <-time.After(d):
			case <-callsCtx.Done():
			}
		}
		if callsCtx.Err() != nil {
			break
		}
		// 每 20 次请求中有 17 次交给最后计数的副本，其余 3 次各交给一个副本。
		node := nodes[min(i%20, len(nodes)-1)]
		g.Go(func() error { return requestQuota(callsCtx, node, tenant, i+len(nodes), &refused) })
	}
	require.NoError(t, g.Wait())
	elapsed := time.Since(start)
	var pending int64
	err = f.Admin.QueryRow(ctx, `SELECT count(*) FROM timer WHERE tenant_id=$1 AND state='pending'`, tenant).Scan(&pending)
	require.NoError(t, err)
	t.Logf("4 副本，85%% 请求交给同一副本，持续 %s，拒绝 %d 条，共 %d 条待投递，超出 %.4f%%",
		elapsed, refused.Load(), pending, 100*float64(pending-limit)/limit)
	require.Less(t, elapsed, 13*time.Second)
	require.Positive(t, refused.Load())
	require.Equal(t, int64(initial+(samples+len(nodes))*perCall), pending+refused.Load())
	require.GreaterOrEqual(t, pending, int64(limit))
	require.LessOrEqual(t, pending, int64(limit+limit/100))
}

func requestQuota(ctx context.Context, n *testutil.Node, tenant string, batch int, refused *atomic.Int64) error {
	items := make([]*schedulerv1.TimerSpec, perCall)
	for i := range items {
		items[i] = &schedulerv1.TimerSpec{
			TenantId: tenant, Kind: "quota", Key: strconv.Itoa(batch*perCall + i),
			Version: 1, FireTime: timestamppb.New(time.Now().Add(time.Hour)), Payload: make([]byte, 300),
		}
	}
	res, err := n.API.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: items})
	if err != nil {
		return fmt.Errorf("%s 登记配额批次 %d: %w", n.ID, batch, err)
	}
	for _, r := range res.GetResults() {
		switch r.GetOutcome() {
		case schedulerv1.ScheduleResult_OUTCOME_CREATED:
		case schedulerv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED:
			refused.Add(1)
		default:
			return fmt.Errorf("配额测试未知结果 %v", r.GetOutcome())
		}
	}
	return nil
}
