//go:build integration

package scheduler

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/integration/scheduler/testutil"
)

func suiteEnabled(name string) bool {
	return slices.Contains(strings.Split(os.Getenv("IOT_TEST_SUITE"), ","), name)
}

// TestReplicaFailure 是长时故障回归。每次等待完整的 60 秒稳定窗口，核对期间没有发生任何租约换手。
func TestReplicaFailure(t *testing.T) {
	if !suiteEnabled("scheduler-faults") {
		t.Skip("长时故障回归需要 IOT_TEST_SUITE=scheduler-faults")
	}
	f := suite.NewCluster(t, 0)
	a, b := f.Start(t, "a", false), f.Start(t, "b", false)
	nodes := map[string]*testutil.Node{"a": a, "b": b}
	both := map[string]int{"a": 8, "b": 8}
	require.Eventually(t, func() bool { return f.Balanced(t.Context(), both) }, 25*time.Second, 100*time.Millisecond)
	checkReplicaFaults(t, f, nodes, both)
	t.Run("global_postgres", func(t *testing.T) {
		ctx := t.Context()
		req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{{
			TenantId: idgen.NewString(), Kind: "probe", Key: "db", FireTime: timestamppb.New(time.Now().Add(10 * time.Second)),
		}}}
		res, err := a.API.ScheduleTimers(ctx, req)
		require.NoError(t, err)
		f.PGProxy.Cut()
		t.Cleanup(f.PGProxy.Restore)
		assertStable(t, f, time.Minute)
		for _, n := range nodes {
			lag, ok := n.Metric(ctx, "iot_scheduler_dispatch_lag_seconds")
			require.True(t, ok)
			require.Greater(t, lag, 50.)
		}
		f.PGProxy.Restore()
		stream, err := f.JS.Stream(ctx, mq.StreamTimers)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			msg, err := stream.GetLastMsgForSubject(ctx, mq.TimerSubject("processor", "probe"))
			return err == nil && msg.Header.Get(mq.HeaderID) == res.GetResults()[0].GetFireId()
		}, 7*time.Second, 100*time.Millisecond)
	})
	t.Run("global_valkey", func(t *testing.T) {
		f.CacheProxy.Cut()
		t.Cleanup(f.CacheProxy.Restore)
		assertStable(t, f, 10*time.Second)
	})
}

// TestThreeReplicaIsolation 要求失联持有者的分片在其余两个健康副本之间重新均分。
func TestThreeReplicaIsolation(t *testing.T) {
	if !suiteEnabled("scheduler-faults") {
		t.Skip("长时故障回归需要 IOT_TEST_SUITE=scheduler-faults")
	}
	f := suite.NewCluster(t, 0)
	normal := map[string]int{"a": 6, "b": 5, "c": 5}
	nodes := map[string]*testutil.Node{}
	for _, id := range []string{"a", "b", "c"} {
		nodes[id] = f.Start(t, id, false)
	}
	require.Eventually(t, func() bool { return f.Balanced(t.Context(), normal) }, 35*time.Second, 200*time.Millisecond)
	checkReplicaFaults(t, f, nodes, normal)
}

func checkReplicaFaults(t *testing.T, f *testutil.Cluster, nodes map[string]*testutil.Node, normal map[string]int) {
	t.Helper()
	for _, fault := range []string{"nats", "postgres", "platform"} {
		t.Run(fault, func(t *testing.T) {
			e, err := f.Bucket.Get(t.Context(), "outbox.scheduler")
			require.NoError(t, err)
			victim := nodes[string(e.Value())]
			require.NotNil(t, victim)
			want := map[string]int{}
			for id := range nodes {
				if id != victim.ID {
					want[id] = 16 / (len(nodes) - 1)
				}
			}
			// 任一断言失败也要恢复代理，以免污染下一项故障注入。
			t.Cleanup(victim.NATS.Restore)
			t.Cleanup(victim.App.Restore)
			t.Cleanup(victim.Platform.Restore)
			switch fault {
			case "nats":
				victim.NATS.Cut()
			case "postgres":
				victim.App.Cut()
				victim.Platform.Cut()
			case "platform":
				victim.Platform.Cut()
			}
			start := time.Now()
			require.Eventually(t, func() bool {
				return f.Balanced(t.Context(), want)
			}, 20*time.Second, 150*time.Millisecond)
			t.Logf("%s 单点断开后全部接管耗时 %s", fault, time.Since(start))
			if fault != "postgres" {
				require.True(t, victim.Ready(t.Context()))
			}
			assertStable(t, f, time.Minute)
			victim.NATS.Restore()
			victim.Platform.Restore()
			victim.App.Restore()
			require.Eventually(t, func() bool { return f.Balanced(t.Context(), normal) }, 35*time.Second, 200*time.Millisecond)
		})
	}
}

func assertStable(t *testing.T, f *testutil.Cluster, window time.Duration) {
	t.Helper()
	ctx := t.Context()
	watcher, err := f.Bucket.WatchAll(ctx, jetstream.UpdatesOnly())
	require.NoError(t, err)
	defer func() { require.NoError(t, watcher.Stop()) }()
	expected := map[string]string{}
	for shard, id := range f.Owners(ctx) {
		require.NotEmpty(t, id)
		expected[fmt.Sprintf("shard-%02d.scheduler", shard)] = id
	}
	relay, err := f.Bucket.Get(ctx, "outbox.scheduler")
	require.NoError(t, err)
	expected[relay.Key()] = string(relay.Value())
	expiry := time.NewTimer(window)
	defer expiry.Stop()
	for {
		select {
		case <-expiry.C:
			return
		case e := <-watcher.Updates():
			require.NotNil(t, e)
			require.Equal(t, jetstream.KeyValuePut, e.Operation(), e.Key())
			require.Equal(t, expected[e.Key()], string(e.Value()), e.Key())
		}
	}
}

// TestThreeReplicas 在双向各 2ms 延迟的 NATS 通路上重复正常退出和 SIGKILL。
// 这里检查每个分片从 DELETE 到接管者 PUT 的实际间隔，排除正常退出前仍在投递的三秒准备期。
func TestThreeReplicas(t *testing.T) {
	if !suiteEnabled("scheduler-handoff") {
		t.Skip("延迟换手回归需要 IOT_TEST_SUITE=scheduler-handoff")
	}
	f := suite.NewCluster(t, 2*time.Millisecond)
	f.Start(t, "a", true)
	b := f.Start(t, "b", true)
	require.Eventually(t, func() bool {
		return f.Balanced(t.Context(), map[string]int{"a": 8, "b": 8})
	}, 25*time.Second, 200*time.Millisecond)
	for _, action := range []string{"shutdown", "kill"} {
		t.Run(action, func(t *testing.T) {
			for i := range 20 {
				node := f.Start(t, fmt.Sprintf("c%02d", i), true)
				three := map[string]int{"a": 6, "b": 5, node.ID: 5}
				require.Eventually(t, func() bool {
					// 新加入者的并发竞选可能先短暂超过目标，再释放多余的分片。
					for range 2 {
						if !f.Balanced(t.Context(), three) {
							return false
						}
					}
					return true
				}, 30*time.Second, 150*time.Millisecond)
				if action == "shutdown" {
					checkHandoff(t, f, node, 5, map[string]int{"a": 8, "b": 8})
				} else {
					start := time.Now()
					node.Kill(t)
					require.Eventually(t, func() bool {
						return f.Balanced(t.Context(), map[string]int{"a": 8, "b": 8})
					}, 20*time.Second, 150*time.Millisecond)
					t.Logf("第 %d 轮 SIGKILL 接管耗时 %s", i+1, time.Since(start))
				}
			}
		})
	}
	t.Run("two", func(t *testing.T) {
		checkHandoff(t, f, b, 8, map[string]int{"a": 16})
	})
}

func checkHandoff(t *testing.T, f *testutil.Cluster, node *testutil.Node, owned int, want map[string]int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	keys := map[string]time.Time{}
	for shard, id := range f.Owners(ctx) {
		if id == node.ID {
			keys[fmt.Sprintf("shard-%02d.scheduler", shard)] = time.Time{}
		}
	}
	require.Len(t, keys, owned)
	watcher, err := f.Bucket.WatchAll(ctx, jetstream.UpdatesOnly())
	require.NoError(t, err)
	defer func() { require.NoError(t, watcher.Stop()) }()
	node.Stop(t)
	// 只测量同一台 NATS 服务器看到的释放和首次重新取得，排除监测轮询与测量端的时间偏差。
	var longest time.Duration
	for len(keys) != 0 {
		select {
		case <-ctx.Done():
			t.Fatalf("未观察到所有分片的换手，剩余 %v", keys)
		case e := <-watcher.Updates():
			require.NotNil(t, e)
			instant, ok := keys[e.Key()]
			if !ok {
				continue
			}
			switch {
			case instant.IsZero() && e.Operation() == jetstream.KeyValueDelete:
				keys[e.Key()] = e.Created()
			case !instant.IsZero() && e.Operation() == jetstream.KeyValuePut:
				require.Contains(t, want, string(e.Value()))
				longest = max(longest, e.Created().Sub(instant))
				delete(keys, e.Key())
			}
		}
	}
	t.Logf("副本 %s 正常退出，单分片最长停顿 %s", node.ID, longest)
	require.LessOrEqual(t, longest, time.Second)
	require.Eventually(t, func() bool { return f.Balanced(ctx, want) }, 2*time.Second, 100*time.Millisecond)
}
