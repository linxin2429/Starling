//go:build integration

package scheduler

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/integration/scheduler/testutil"
)

func TestRecovery(t *testing.T) {
	f := suite.NewCluster(t, 0)
	a, b := f.Start(t, "a", true), f.Start(t, "b", true)
	require.Eventually(t, func() bool {
		return f.Balanced(t.Context(), map[string]int{"a": 8, "b": 8})
	}, 25*time.Second, 100*time.Millisecond)
	checkIndexFallback(t, f, b)
	count, rounds := 1000, 1
	if suiteEnabled("scheduler") {
		count, rounds = 50000, 2
	}
	want := map[string]string{}
	for i := range rounds {
		if i > 0 {
			a = f.Start(t, "a2", true)
			require.Eventually(t, func() bool {
				return f.Balanced(t.Context(), map[string]int{"a2": 8, "b": 8})
			}, 25*time.Second, 100*time.Millisecond)
		}
		runFailure(t, f, a, b, count, want)
		f.RestartNATS(t, func() {
			require.True(t, b.Ready(t.Context()))
			checkOffline(t, b, want)
		})
		require.Eventually(t, func() bool { return f.Balanced(t.Context(), map[string]int{"b": 16}) },
			25*time.Second, 150*time.Millisecond)
	}
	checkPostgresOutage(t, f, b)
	// 每轮应产生 count 条到期，再加一条 NATS 停机期间的补投递。
	require.Equal(t, (count+1)*rounds, len(want))
	verifyFires(t, f, want)
	t.Logf("登记 %d 个身份，强制结束 %d 次，逐一核对 %d 个应投递的 fire_id", count*rounds, rounds, len(want))
}

// 消息流断开期间，登记、重试和取消都仍由 PG 完成。恢复后按原 fire_id 补投递。
func checkOffline(t *testing.T, b *testutil.Node, want map[string]string) {
	t.Helper()
	ctx := t.Context()
	item := &schedulerv1.TimerSpec{
		TenantId: idgen.NewString(), Kind: "debounce", Key: "while-offline", FireTime: timestamppb.Now(),
	}
	req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}}
	scheduled, err := b.API.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	got := scheduled.GetResults()[0]
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_CREATED, got.GetOutcome())
	retry, err := b.API.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_UNCHANGED, retry.GetResults()[0].GetOutcome())
	require.Equal(t, got.GetFireId(), retry.GetResults()[0].GetFireId())
	ref := &schedulerv1.TimerRef{TenantId: item.GetTenantId(), Kind: item.GetKind(), Key: item.GetKey()}
	res, err := b.API.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: []*schedulerv1.TimerRef{ref}})
	require.NoError(t, err)
	require.Equal(t, schedulerv1.CancelResult_OUTCOME_CANCELED, res.GetResults()[0].GetOutcome())
	want[got.GetFireId()] = item.GetKey()
}

func checkIndexFallback(t *testing.T, f *testutil.Cluster, n *testutil.Node) {
	t.Helper()
	ctx := t.Context()
	tenant := idgen.NewString()
	_, ok := n.Metric(ctx, `iot_scheduler_fire_delay_seconds_bucket{le="1"}`)
	require.True(t, ok, "必须能采集 1 秒内投递完成的 PubAck 时延桶")
	require.NoError(t, f.Valkey.Do(ctx, "CLIENT", "PAUSE", 2000, "ALL").Err())
	require.Eventually(t, func() bool {
		value, ok := n.Metric(ctx, "iot_scheduler_index_degraded")
		return ok && value == 1
	}, time.Second, 25*time.Millisecond)
	check := func(key string, delay time.Duration) {
		start := time.Now()
		due := start.Add(delay)
		item := &schedulerv1.TimerSpec{TenantId: tenant, Kind: "fallback", Key: key, FireTime: timestamppb.New(due)}
		got, err := n.API.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}})
		require.NoError(t, err)
		require.Less(t, time.Since(start), time.Second)
		id := got.GetResults()[0].GetFireId()
		if key == "flushed" {
			require.NoError(t, f.Valkey.FlushAll(ctx).Err())
		}
		stream, err := f.JS.Stream(ctx, mq.StreamTimers)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			msg, err := stream.GetLastMsgForSubject(ctx, mq.TimerSubject("processor", "fallback"))
			return err == nil && msg.Header.Get(mq.HeaderID) == id &&
				!msg.Time.Before(due.Truncate(time.Microsecond)) && msg.Time.Sub(due) < time.Second
		}, 2*time.Second, 25*time.Millisecond)
	}
	check("paused", 0)
	require.Eventually(t, func() bool {
		value, ok := n.Metric(ctx, "iot_scheduler_index_degraded")
		return ok && value == 0
	}, 5*time.Second, 100*time.Millisecond)
	check("flushed", 750*time.Millisecond)
	f.CacheProxy.Cut()
	check("offline", 0)
	require.True(t, n.Ready(ctx))
	f.CacheProxy.Restore()
}

func runFailure(t *testing.T, f *testutil.Cluster, a, b *testutil.Node, count int, want map[string]string) {
	t.Helper()
	ctx := t.Context()
	tenant := idgen.NewString()
	// 前五分之一由待终止的副本完成登记，最后一批返回成功后立即发送 SIGKILL。
	cut := count / 5
	for base := 0; base < cut; base += 100 {
		batch := registerBatch(t, a.API, tenant, base, want)
		batch.finish(t, b.API, want)
	}
	committed := registerBatch(t, a.API, tenant, cut, want)
	started := time.Now()
	a.Kill(t)
	taken := make(chan time.Duration, 1)
	poll, cancel := context.WithDeadline(ctx, started.Add(20*time.Second))
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-poll.Done():
				taken <- 0
				return
			case <-tick.C:
				if f.Balanced(poll, map[string]int{"b": 16}) {
					taken <- time.Since(started)
					return
				}
			}
		}
	})
	committed.finish(t, b.API, want)
	for base := cut + 100; base < count; base += 100 {
		batch := registerBatch(t, b.API, tenant, base, want)
		batch.finish(t, b.API, want)
		if base == count/2 {
			require.NoError(t, f.Valkey.FlushAll(ctx).Err())
		}
	}
	elapsed := <-taken
	require.Positive(t, elapsed)
	require.Less(t, elapsed, 20*time.Second)
	t.Logf("SIGKILL 后等待全部分片与发件箱接管 %s", elapsed)
}

type pendingBatch struct {
	refs    []*schedulerv1.TimerRef
	replace []*schedulerv1.TimerSpec
}

// 每批模拟迟到到期、提前取消、提前替换、到期后替换四种时序，各占四分之一。
func registerBatch(t *testing.T, client schedulerv1.InternalServiceClient, tenant string, base int,
	want map[string]string,
) pendingBatch {
	t.Helper()
	ctx := t.Context()
	now := time.Now()
	specs := make([]*schedulerv1.TimerSpec, 0, 100)
	for i := range 100 {
		fire := now.Add(-time.Second)
		if i%4 == 1 || i%4 == 2 {
			fire = now.Add(time.Hour)
		}
		specs = append(specs, &schedulerv1.TimerSpec{
			TenantId: tenant, Kind: "debounce", Key: fmt.Sprint(base + i),
			Version: 1, FireTime: timestamppb.New(fire), Payload: make([]byte, 300),
		})
	}
	scheduled, err := client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: specs})
	require.NoError(t, err)
	require.Len(t, scheduled.GetResults(), len(specs))
	var refs []*schedulerv1.TimerRef
	var replace []*schedulerv1.TimerSpec
	for i, r := range scheduled.GetResults() {
		require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_CREATED, r.GetOutcome())
		item := specs[i]
		if i%4 == 0 || i%4 == 3 {
			want[r.GetFireId()] = item.GetKey()
		}
		if i%4 < 2 {
			refs = append(refs, &schedulerv1.TimerRef{TenantId: tenant, Kind: item.GetKind(), Key: item.GetKey(), MaxVersion: new(int64(1))})
		} else {
			item.Version = 2
			item.FireTime = timestamppb.New(now)
			replace = append(replace, item)
		}
	}
	return pendingBatch{refs: refs, replace: replace}
}

func (b pendingBatch) finish(t *testing.T, client schedulerv1.InternalServiceClient, want map[string]string) {
	t.Helper()
	ctx := t.Context()
	res, err := client.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: b.refs})
	require.NoError(t, err)
	require.Len(t, res.GetResults(), len(b.refs))
	updates, err := client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: b.replace})
	require.NoError(t, err)
	require.Len(t, updates.GetResults(), len(b.replace))
	for i, r := range updates.GetResults() {
		require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_REPLACED, r.GetOutcome())
		want[r.GetFireId()] = b.replace[i].GetKey()
	}
}

func checkPostgresOutage(t *testing.T, f *testutil.Cluster, n *testutil.Node) {
	t.Helper()
	f.PGProxy.Cut()
	req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{
		{TenantId: idgen.NewString(), Kind: "fallback", Key: "recover", FireTime: timestamppb.Now()},
	}}
	_, err := n.API.ScheduleTimers(t.Context(), req)
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	f.PGProxy.Restore()
	require.Eventually(t, func() bool {
		_, err := n.API.ScheduleTimers(t.Context(), req)
		return err == nil
	}, 5*time.Second, 200*time.Millisecond)
}

func verifyFires(t *testing.T, f *testutil.Cluster, want map[string]string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	consumer, err := f.JS.CreateConsumer(ctx, mq.StreamTimers, jetstream.ConsumerConfig{
		Durable: "verify", FilterSubject: mq.TimerSubject("processor", "debounce"), AckPolicy: jetstream.AckExplicitPolicy,
		MaxAckPending: 4000,
	})
	require.NoError(t, err)
	got := make(map[string]string, len(want))
	for len(got) < len(want) && ctx.Err() == nil {
		batch, err := consumer.Fetch(min(1000, len(want)-len(got)), jetstream.FetchMaxWait(time.Second))
		require.NoError(t, err)
		for msg := range batch.Messages() {
			var event eventv1.TimerFired
			require.NoError(t, proto.Unmarshal(msg.Data(), &event))
			id := event.GetFireId()
			require.Equal(t, id, msg.Headers().Get(mq.HeaderMsgID))
			require.Equal(t, want[id], event.GetKey(), id)
			if _, duplicate := got[id]; duplicate {
				t.Fatalf("重复到期消息 %s", id)
			}
			got[id] = event.GetKey()
			require.NoError(t, msg.Ack())
		}
		require.NoError(t, batch.Error())
	}
	require.Equal(t, len(want), len(got))
	// 等所有可能的补投递都收到 PubAck，再核对流中没有迟到的额外消息。
	require.Eventually(t, func() bool {
		var done bool
		err := f.Admin.QueryRow(ctx, `
 SELECT NOT EXISTS (SELECT 1 FROM timer WHERE kind='debounce' AND state='pending')
    AND NOT EXISTS (SELECT 1 FROM mq_outbox WHERE subject='timer.processor.debounce' AND published_at IS NULL)`).Scan(&done)
		return err == nil && done
	}, 30*time.Second, 200*time.Millisecond)
	require.Eventually(t, func() bool {
		info, err := consumer.Info(ctx)
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, 3*time.Second, 100*time.Millisecond)
}
