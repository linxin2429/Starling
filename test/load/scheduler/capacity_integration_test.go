//go:build integration

// Package scheduler 测量独立服务的内部批量接口和到期投递。模拟器的设备全链路验收另由 pipeline 场景运行。
package scheduler

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/integration/scheduler/testutil"
)

var suite testutil.Suite

func TestMain(m *testing.M) {
	if !loadEnabled() {
		os.Exit(m.Run())
	}
	os.Exit(suite.Run(m))
}

const (
	peakRate = 1700
	perCall  = 8
	seconds  = 60
)

func loadEnabled() bool {
	return slices.Contains(strings.Split(os.Getenv("IOT_TEST_SUITE"), ","), "load")
}

func requireLoad(t *testing.T) {
	t.Helper()
	if !loadEnabled() {
		t.Skip("按 TEST-46 设置 IOT_TEST_SUITE=load")
	}
}

func TestCapacity(t *testing.T) {
	requireLoad(t)
	cluster := suite.NewLoadCluster(t)
	a, b := cluster.Start(t, "a", true), cluster.Start(t, "b", true)
	require.Eventually(t, func() bool {
		return cluster.Balanced(t.Context(), map[string]int{"a": 8, "b": 8})
	}, 25*time.Second, 100*time.Millisecond)
	for _, scenario := range []struct {
		kind          string
		tenants, rate int
		degraded      bool
	}{
		{"steady", 1, 100, false},
		{"single", 1, peakRate, false},
		{"many", 1000, peakRate, false},
		{"offline", 1, peakRate, true},
	} {
		t.Run(scenario.kind, func(t *testing.T) {
			// 某个场景中途失败时，已提交的请求仍会投递。等到无待投递行再截取下一组的直方图。
			require.Eventually(t, func() bool {
				var empty bool
				err := cluster.Admin.QueryRow(t.Context(),
					"SELECT NOT EXISTS(SELECT 1 FROM timer WHERE state='pending')").Scan(&empty)
				return err == nil && empty
			}, 10*time.Second, 100*time.Millisecond)
			if scenario.degraded {
				cluster.CacheProxy.Cut()
				t.Cleanup(cluster.CacheProxy.Restore)
				require.Eventually(t, func() bool {
					x, _ := a.Metric(t.Context(), "iot_scheduler_index_degraded")
					y, _ := b.Metric(t.Context(), "iot_scheduler_index_degraded")
					return x == 1 && y == 1
				}, 3*time.Second, 100*time.Millisecond)
			}
			runWorkload(t, cluster, scenario.kind, scenario.tenants, scenario.rate, []*testutil.Node{a, b})
		})
	}
}

type call struct {
	schedule, cancel time.Duration
	fires            []string
}

// sample 使用隔离测试库的提交计数和 WAL 位置。PG 计数异步刷新，事务速率仅作负载对照。
type sample struct {
	commits int64
	wal     int64
	fetched int64
}

func measure(t *testing.T, f *testutil.Cluster) sample {
	t.Helper()
	var s sample
	err := f.Admin.QueryRow(t.Context(), `
 SELECT xact_commit,pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint,
        (SELECT idx_tup_fetch FROM pg_stat_user_indexes WHERE indexrelname='uk_timer_tenant_id_owner_kind_timer_key')
 FROM pg_stat_database WHERE datname=current_database()`).Scan(&s.commits, &s.wal, &s.fetched)
	require.NoError(t, err)
	return s
}

func runWorkload(t *testing.T, f *testutil.Cluster, kind string, n, rate int, nodes []*testutil.Node) {
	t.Helper()
	tenants := make([]string, n)
	for i := range tenants {
		tenants[i] = idgen.NewString()
	}
	entries := rate * seconds
	calls := entries / perCall
	timings := make([]call, calls)
	before := observe(t, nodes)
	g, ctx := errgroup.WithContext(t.Context())
	g.SetLimit(32)
	initial := measure(t, f)
	maxPending, nextSample := 0, rate
	var measureErr error
	start := time.Now()
	for i := range calls {
		due := start.Add(time.Second * time.Duration(i*perCall) / time.Duration(rate))
		if d := time.Until(due); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
			}
		}
		if ctx.Err() != nil {
			break
		}
		if i*perCall >= nextSample {
			nextSample += rate
			var pending int
			if err := f.Admin.QueryRow(ctx, "SELECT count(*) FROM timer WHERE state='pending'").Scan(&pending); err != nil {
				measureErr = err
				break
			}
			maxPending = max(maxPending, pending)
		}
		g.Go(func() error {
			return submit(ctx, nodes[i%len(nodes)].API, kind, tenants, i, &timings[i])
		})
		g.Go(func() error {
			return cancelBatch(ctx, nodes[(i+1)%len(nodes)].API, kind, tenants, i, &timings[i])
		})
	}
	require.NoError(t, g.Wait())
	require.NoError(t, measureErr)
	elapsed := time.Since(start)
	end := measure(t, f)
	t.Logf("目标每秒 %d 条，实际每秒 %.1f 条，PG 每秒提交约 %.1f 次，WAL 每秒约 %.2f MB，每秒采样待投递最多 %d 条，身份唯一索引回表 %d 行",
		rate, float64(entries)/elapsed.Seconds(), float64(end.commits-initial.commits)/elapsed.Seconds(),
		float64(end.wal-initial.wal)/1e6/elapsed.Seconds(), maxPending, end.fetched-initial.fetched)
	created := make(map[string]bool, entries)
	schedule, cancel := make([]time.Duration, calls), make([]time.Duration, calls)
	for i, c := range timings {
		schedule[i], cancel[i] = c.schedule, c.cancel
		for _, id := range c.fires {
			created[id] = true
		}
	}
	require.Equal(t, entries, len(created))
	delays := collect(t, f, kind, created)
	require.Eventually(t, func() bool {
		var fired int
		err := f.Admin.QueryRow(t.Context(), "SELECT count(*) FROM timer WHERE kind=$1 AND state='fired'", kind).Scan(&fired)
		return err == nil && fired == entries
	}, 10*time.Second, 100*time.Millisecond)
	after := observe(t, nodes)
	acknowledged := report(t, before, after, entries)
	t.Logf("租户 %d，%d 次登记和取消，耗时 %s，登记 P99 %s，取消 P99 %s，写流 P99 %s，1 秒内确认 %.4f%%",
		n, calls, elapsed, p99(schedule), p99(cancel), p99(delays), 100*acknowledged/float64(entries))
	require.Less(t, elapsed, 61*time.Second)
	require.Less(t, p99(schedule), 100*time.Millisecond)
	require.Less(t, p99(cancel), 100*time.Millisecond)
	require.Less(t, p99(delays), time.Second)
	require.GreaterOrEqual(t, acknowledged, float64(entries)*.99)
}

func submit(ctx context.Context, client schedulerv1.InternalServiceClient, kind string, tenants []string,
	batch int, out *call,
) error {
	items := make([]*schedulerv1.TimerSpec, perCall)
	fireAt := timestamppb.New(time.Now().Add(time.Second))
	for i := range items {
		n := batch*perCall + i
		items[i] = &schedulerv1.TimerSpec{
			Kind: kind, Key: strconv.Itoa(n), TenantId: tenants[n%len(tenants)],
			Version: 1, FireTime: fireAt, Payload: make([]byte, 300),
		}
	}
	start := time.Now()
	res, err := client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: items})
	out.schedule = time.Since(start)
	if err != nil {
		return fmt.Errorf("第 %d 批登记: %w", batch, err)
	}
	for _, r := range res.GetResults() {
		if r.GetOutcome() != schedulerv1.ScheduleResult_OUTCOME_CREATED {
			return fmt.Errorf("登记结果 %v", r.GetOutcome())
		}
		out.fires = append(out.fires, r.GetFireId())
	}
	return nil
}

// 取消使用独立身份，模拟先到达的 CONNECT。既测取消写负载，也让全部登记真实投递。
func cancelBatch(ctx context.Context, client schedulerv1.InternalServiceClient, kind string, tenants []string,
	batch int, out *call,
) error {
	items := make([]*schedulerv1.TimerRef, perCall)
	for i := range items {
		n := batch*perCall + i
		items[i] = &schedulerv1.TimerRef{
			Kind: kind, Key: "c" + strconv.Itoa(n), TenantId: tenants[n%len(tenants)],
			MaxVersion: new(int64(1)),
		}
	}
	start := time.Now()
	res, err := client.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: items})
	out.cancel = time.Since(start)
	if err != nil {
		return fmt.Errorf("第 %d 批取消: %w", batch, err)
	}
	if len(res.GetResults()) != perCall {
		return fmt.Errorf("第 %d 批取消响应缺项", batch)
	}
	for _, r := range res.GetResults() {
		if r.GetOutcome() != schedulerv1.CancelResult_OUTCOME_NOT_FOUND {
			return fmt.Errorf("取消结果 %v", r.GetOutcome())
		}
	}
	return nil
}

func p99(samples []time.Duration) time.Duration {
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	return sorted[(len(sorted)*99+99)/100-1]
}

type observation struct {
	at       time.Time
	count    float64
	buckets  map[float64]float64
	cpu, rss map[string]float64
}

func observe(t *testing.T, nodes []*testutil.Node) observation {
	t.Helper()
	const cpu = "process_cpu_seconds_total"
	const rss = "process_resident_memory_bytes"
	const count = "iot_scheduler_fire_delay_seconds_count"
	bounds := []float64{.01, .025, .05, .1, .2, .3, .5, .7, .8, .9, .95, 1}
	keys := make([]string, 0, 3+len(bounds))
	keys = append(keys, cpu, rss, count)
	offset := len(keys)
	for _, le := range bounds {
		keys = append(keys, fmt.Sprintf(`iot_scheduler_fire_delay_seconds_bucket{le="%g"}`, le))
	}
	o := observation{at: time.Now(), buckets: map[float64]float64{}, cpu: map[string]float64{}, rss: map[string]float64{}}
	for _, n := range nodes {
		got, ok := n.Snapshot(t.Context(), keys...)
		require.True(t, ok, "未抓取到完整的进程资源和 PubAck 时延桶")
		o.count += got[count]
		o.cpu[n.ID] = got[cpu]
		o.rss[n.ID] = got[rss]
		for i, le := range bounds {
			o.buckets[le] += got[keys[offset+i]]
		}
	}
	return o
}

func report(t *testing.T, before, after observation, entries int) float64 {
	t.Helper()
	require.Equal(t, float64(entries), after.count-before.count, "逐条确认的统计应与计划投递的数量相同")
	var upper float64
	for le, n := range after.buckets {
		if n-before.buckets[le] >= float64(entries)*.99 && (upper == 0 || le < upper) {
			upper = le
		}
	}
	elapsed := after.at.Sub(before.at).Seconds()
	for _, id := range slices.Sorted(maps.Keys(after.cpu)) {
		t.Logf("副本 %s 从登记到末批核对完成平均 %.3f 核，结束时 RSS %.1f MiB",
			id, (after.cpu[id]-before.cpu[id])/elapsed, after.rss[id]/(1<<20))
	}
	if upper > 0 {
		t.Logf("PubAck 时延 P99 所在桶的上界 %g 秒", upper)
	}
	return after.buckets[1] - before.buckets[1]
}

func collect(t *testing.T, f *testutil.Cluster, kind string, want map[string]bool) []time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	c, err := f.JS.CreateConsumer(ctx, mq.StreamTimers, jetstream.ConsumerConfig{
		Durable: "load_" + kind, FilterSubject: mq.TimerSubject("processor", kind), AckPolicy: jetstream.AckExplicitPolicy,
		MaxAckPending: 4000,
	})
	require.NoError(t, err)
	times := make([]time.Duration, 0, len(want))
	for len(want) > 0 && ctx.Err() == nil {
		batch, err := c.Fetch(min(1000, len(want)), jetstream.FetchMaxWait(time.Second))
		require.NoError(t, err)
		for msg := range batch.Messages() {
			var fired eventv1.TimerFired
			if err := proto.Unmarshal(msg.Data(), &fired); err != nil {
				t.Fatal(err)
			}
			id := fired.GetFireId()
			if !want[id] || msg.Headers().Get(mq.HeaderMsgID) != id || len(fired.GetPayload()) != 300 {
				t.Fatalf("重复、未知或内容错误的到期消息 %s", id)
			}
			delete(want, id)
			md, err := msg.Metadata()
			if err != nil {
				t.Fatal(err)
			}
			due := fired.GetFireTime().AsTime()
			if registered := fired.GetScheduleTime().AsTime(); registered.After(due) {
				due = registered
			}
			times = append(times, md.Timestamp.Sub(due))
			if err := msg.Ack(); err != nil {
				t.Fatal(err)
			}
		}
		require.NoError(t, batch.Error())
	}
	require.Zero(t, len(want))
	require.Eventually(t, func() bool {
		info, err := c.Info(ctx)
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	}, 5*time.Second, 100*time.Millisecond)
	return times
}
