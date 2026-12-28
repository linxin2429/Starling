//go:build integration

package p3

import (
	"context"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

const (
	td      = "data-writer-tdengine"
	latest  = "data-writer-latest"
	eval    = "rule-eval"
	archive = "data-rule-exec"
	outage  = time.Minute
)

type binding struct {
	stream, durable, filter string
	ackWait                 time.Duration
	attempts, pending       int
}

// 参数和 iotctl nats init 的 P3 部署契约一致，不缩短服务端确认期限。
func interests(events string) []binding {
	return []binding{
		{events, td, mq.EventsFilter(), time.Minute, 8, 6512},
		{events, latest, mq.EventTypeFilter(mq.EventTypeProp), 30 * time.Second, 8, 2560},
		{events, eval, mq.EventsFilter(), 30 * time.Second, 5, 4096},
		{mq.StreamRuleExec, archive, mq.RuleExecFilter(), time.Minute, 8, 8192},
	}
}

func prepare(t *testing.T, c *natscluster.Cluster) []binding {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	opts := mq.StreamOptions{Replicas: 3, Storage: jetstream.FileStorage, MaxBytes: 1 << 20}
	events, records := mq.EventsStream(0, opts), mq.RuleExecStream(opts)
	require.NoError(t, mq.EnsureStreams(ctx, c.JS, events, records))
	require.NoError(t, mq.VerifyStreams(ctx, c.JS, events, records))
	bindings := interests(events.Name)
	for _, b := range bindings {
		_, err := c.JS.CreateConsumer(ctx, b.stream, jetstream.ConsumerConfig{
			Durable: b.durable, FilterSubjects: []string{b.filter}, AckPolicy: jetstream.AckExplicitPolicy,
			DeliverPolicy: jetstream.DeliverAllPolicy, AckWait: b.ackWait, MaxDeliver: b.attempts, MaxAckPending: b.pending,
		})
		require.NoError(t, err)
	}
	return bindings
}

func current(group *jetstream.ClusterInfo, down string) bool {
	if group == nil || group.Leader == "" || group.Leader == down || len(group.Replicas) != 2 {
		return false
	}
	for _, peer := range group.Replicas {
		if peer.Name != down && (peer.Offline || !peer.Current || peer.Lag != 0) {
			return false
		}
	}
	return true
}

// 流和四个 durable 分别选主、同步。只允许本轮被终止的节点暂缺。
func topology(t *testing.T, c *natscluster.Cluster, bindings []binding, down string) string {
	t.Helper()
	var leader string
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		for _, name := range []string{bindings[0].stream, mq.StreamRuleExec} {
			s, err := c.JS.Stream(ctx, name)
			if err != nil || !current(s.CachedInfo().Cluster, down) {
				return false
			}
			if name == mq.StreamRuleExec {
				leader = s.CachedInfo().Cluster.Leader
			}
		}
		for _, b := range bindings {
			sub, err := c.JS.Consumer(ctx, b.stream, b.durable)
			if err != nil || !current(sub.CachedInfo().Cluster, down) {
				return false
			}
		}
		return true
	}, 35*time.Second, 250*time.Millisecond, "两条流和四个持久消费者未形成预期副本，停机节点 %q", down)
	return leader
}

// 通过实际 server_name 选择入口，不依赖随机映射的宿主端口或集群成员顺序。
func endpoints(t *testing.T, c *natscluster.Cluster, leader string) []string {
	t.Helper()
	urls := c.URLs()
	for i, url := range urls {
		nc, err := nats.Connect(url, nats.UserInfo("startup-check", c.Password("startup-check")),
			nats.NoReconnect(), nats.IgnoreDiscoveredServers())
		require.NoError(t, err)
		name := nc.ConnectedServerName()
		nc.Close()
		if name == leader {
			urls[0], urls[i] = urls[i], urls[0]
			return urls
		}
	}
	t.Fatalf("集群未返回本次 RULE_EXEC 主节点 %q 的入口", leader)
	return nil
}

type client struct {
	*mq.Conn
	disconnected atomic.Bool
	reconnected  atomic.Bool
}

func connect(t *testing.T, c *natscluster.Cluster, user, leader string, urls []string, opts ...nats.Option) *client {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Partitions = 1
	cfg.Name, cfg.User, cfg.Password, cfg.Servers = user, user, c.Password(user), urls
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bus, err := mq.Connect(ctx, cfg, mq.WithNATSOptions(nats.DontRandomize(), nats.IgnoreDiscoveredServers()),
		mq.WithNATSOptions(opts...))
	require.NoError(t, err)
	t.Cleanup(func() {
		end, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer stop()
		require.NoError(t, bus.Close(end))
	})
	require.Equal(t, leader, bus.NATS().ConnectedServerName(), user)
	p := &client{Conn: bus}
	var slow atomic.Bool
	t.Cleanup(func() { require.False(t, slow.Load(), "%s 发生慢消费者丢弃", user) })
	t.Cleanup(bus.Watch(func(e mq.ConnEvent) {
		switch e.Kind {
		case mq.ConnDisconnected:
			p.disconnected.Store(true)
		case mq.ConnReconnected:
			p.reconnected.Store(p.disconnected.Load())
		case mq.ConnSlowConsumer:
			slow.Store(true)
		}
	}))
	return p
}

func (c *client) recovered(t *testing.T, down string) {
	t.Helper()
	require.Eventually(t, func() bool {
		nc := c.NATS()
		return c.reconnected.Load() && nc.IsConnected() && nc.ConnectedServerName() != down
	}, 12*time.Second, 100*time.Millisecond, "%s 未在节点恢复前重连", c.Config().Name)
	t.Logf("%s 已断线并重连 %s → %s", c.Config().Name, down, c.NATS().ConnectedServerName())
}

func requireChaos(t *testing.T) {
	t.Helper()
	if !slices.Contains(strings.Split(os.Getenv("IOT_TEST_SUITE"), ","), "chaos") {
		t.Skip("按 TEST-46 使用 IOT_TEST_SUITE=chaos 显式选择故障演练")
	}
}

// TestP3LeaderOutage 仅杀停本次独立集群中 RULE_EXEC 的主节点，保留同一容器的存储后恢复。
func TestP3LeaderOutage(t *testing.T) {
	requireChaos(t)
	c := natscluster.Start(t)
	bindings := prepare(t, c)
	leader := topology(t, c, bindings, "")
	urls := endpoints(t, c, leader)
	processor := connect(t, c, "processor", leader, urls)
	rule := connect(t, c, "rule-eval", leader, urls)
	writer := connect(t, c, "data-writer", leader, urls)
	flow := newFlow(t, c, bindings, processor, rule, writer)
	flow.initial(t)
	// 确认第一轮投递位置已在副本间同步，故障后不能重建消费者掩盖进度丢失。
	require.Equal(t, leader, topology(t, c, bindings, ""))
	killCtx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	down, err := c.KillLeader(killCtx, mq.StreamRuleExec)
	stop()
	require.NoError(t, err)
	require.Equal(t, leader, down)
	clk := clock.Real()
	start := clk.Now()
	timer := clk.NewTimer(outage)
	defer timer.Stop()
	for _, client := range []*client{processor, rule, writer} {
		client.recovered(t, down)
	}
	next := topology(t, c, bindings, down)
	require.NotEqual(t, down, next)
	t.Logf("RULE_EXEC 主节点 %s → %s，流与消费者恢复多数派耗时 %s", down, next, clk.Since(start))
	flow.degraded(t)
	require.Less(t, clk.Since(start), outage, "停机期间未及时完成新消息交付")
	select {
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	case <-timer.C():
	}
	elapsed := clk.Since(start)
	require.GreaterOrEqual(t, elapsed, outage)
	restartCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, c.Restart(restartCtx, down))
	topology(t, c, bindings, "")
	t.Logf("%s 实际停机 %s 后启动，所有流和消费者已恢复三副本", down, elapsed)
	flow.restored(t)
	topology(t, c, bindings, "")
}
