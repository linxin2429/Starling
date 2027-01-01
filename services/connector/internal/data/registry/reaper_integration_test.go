//go:build integration

package registry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/reaper"
	"github.com/linxin2429/Starling/services/connector/internal/data/publisher"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// startReaper 使用实际选举、发布器和 JetStream 确认。测试环境未提供 product 或 device。
func startReaper(t *testing.T, reg reaper.Registry, cfg conf.Reaper, ttl time.Duration) (jetstream.Stream, *telemetry.Metrics) {
	t.Helper()
	ctx := t.Context()
	nc, err := tcnats.Run(ctx, testutil.NATSImage, testcontainers.WithCmd("-js"), testutil.NATSReady())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(nc)) })
	url, err := nc.ConnectionString(ctx)
	require.NoError(t, err)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	settings := mq.DefaultConfig()
	settings.Servers = []string{url}
	settings.Partitions = 1
	conn, err := mq.Connect(ctx, settings, mq.WithLogger(quiet))
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, conn.Close(closeCtx))
	})
	js := conn.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.UplinkStream(0, mq.StreamOptions{})))
	stream, err := js.Stream(ctx, mq.PartitionStreamName(mq.StreamUplink, 0))
	require.NoError(t, err)
	elector, err := leader.New(ctx, js, leader.Config{}, "reaper.connector", "connector-live", leader.WithLogger(quiet))
	require.NoError(t, err)
	clk := clock.Real()
	logger := telemetry.NewLogger(quiet, clk)
	metrics := telemetry.New(prometheus.NewRegistry())
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"})
	worker := reaper.New(cfg, ttl, reaper.Dependencies{
		Registry: reg, Publisher: publisher.New(pub, settings.Partitions, clk, logger),
		Elector: elector, Clock: clk, Logger: logger, Metrics: metrics,
	})
	work, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(work) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return stream, metrics
}

func encodeReaperSession(s biz.Session) map[string]string {
	return session.Encode(session.Session{
		TenantID: s.TenantID, ProductID: s.ProductID, DeviceID: s.DeviceID, Epoch: s.Epoch, Node: s.Node,
		Revision: s.Revision, ConnectionID: s.ConnectionID(), MQTTVersion: s.MQTTVersion, ConnectTime: s.ConnectTime,
	})
}

func TestReaperRegistry(t *testing.T) {
	for _, mode := range []string{"standalone", "cluster"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			r, _ := openRegistry(t, mode == "cluster")
			t.Run("batch", func(t *testing.T) { checkReaperBatch(t, r) })
			owned, reconnected, damaged, missing := freshSession(t), freshSession(t), freshSession(t), freshSession(t)
			owned.Epoch, reconnected.Epoch, damaged.Epoch = 100, 101, 102
			owned.MQTTVersion = "3.1.1"
			reconnected.Node = "connector-live"
			original := encodeReaperSession(owned)
			require.NoError(t, r.client.HSet(ctx, key(owned.Key), original).Err())
			require.NoError(t, r.client.HSet(ctx, key(reconnected.Key), encodeReaperSession(reconnected)).Err())
			require.NoError(t, r.client.HSet(ctx, key(damaged.Key), "node", damaged.Node).Err())
			require.NoError(t, r.Index(ctx, owned.Node, []biz.Key{owned.Key, reconnected.Key, damaged.Key, missing.Key}))
			require.NoError(t, r.Index(ctx, reconnected.Node, []biz.Key{reconnected.Key}))
			expires := clock.Real().Now().UTC().Add(-time.Second).Truncate(time.Millisecond)
			require.NoError(t, r.client.ZAdd(ctx, session.NodeIndexKey(), redis.Z{Member: owned.Node, Score: float64(expires.UnixMilli())}).Err())
			issued, err := r.Renew(ctx, reconnected.Node, expires, 0, time.Minute)
			require.NoError(t, err)
			require.Positive(t, issued)
			cfg := conf.DefaultConfig().Reaper
			cfg.Interval = 25 * time.Millisecond
			stream, metrics := startReaper(t, r, cfg, 100*time.Millisecond)
			oldIndex := session.NodeSessionsKey(owned.Node)
			require.Eventually(t, func() bool {
				ids, err := r.client.SMembers(ctx, oldIndex).Result()
				return err == nil && len(ids) == 1 && ids[0] == damaged.ClientID()
			}, 15*time.Second, 25*time.Millisecond)
			state, err := r.client.Get(ctx, leaseKey(owned.Node)).Result()
			require.NoError(t, err)
			require.Equal(t, "reaped", state)
			require.Equal(t, 1.0, promtest.ToFloat64(metrics.ExpiredNodes))
			_, err = r.client.HGet(ctx, key(owned.Key), "node").Result()
			require.ErrorIs(t, err, redis.Nil)
			present, err := r.client.SIsMember(ctx, session.NodeSessionsKey(reconnected.Node), reconnected.ClientID()).Result()
			require.NoError(t, err)
			require.True(t, present)
			rows, err := r.LookupMany(ctx, []biz.Key{reconnected.Key})
			require.NoError(t, err)
			require.Equal(t, reconnected, rows[0].Session)
			checkDisconnect(t, stream, 1, owned, expires)
			// 损坏项保留至修复，下轮回收不重发已成功的条目。
			require.NoError(t, r.client.HSet(ctx, key(damaged.Key), encodeReaperSession(damaged)).Err())
			require.Eventually(t, func() bool {
				_, err := r.client.ZScore(ctx, session.NodeIndexKey(), owned.Node).Result()
				return errors.Is(err, redis.Nil) && promtest.ToFloat64(metrics.ExpiredNodes) == 0
			}, 15*time.Second, 25*time.Millisecond)
			require.Equal(t, 2.0, promtest.ToFloat64(metrics.Reaped))
			for _, k := range []string{oldIndex, key(damaged.Key)} {
				n, err := r.client.Exists(ctx, k).Result()
				require.NoError(t, err)
				require.Zero(t, n)
			}
			checkDisconnect(t, stream, 2, damaged, expires)
			issued, err = r.Renew(ctx, owned.Node, expires, 0, time.Minute)
			require.NoError(t, err)
			require.Zero(t, issued)
		})
	}
}

func checkDisconnect(t *testing.T, stream jetstream.Stream, seq uint64, s biz.Session, expires time.Time) {
	t.Helper()
	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	require.Equal(t, seq, info.State.Msgs)
	msg, err := stream.GetMsg(t.Context(), seq)
	require.NoError(t, err)
	var e eventv1.UplinkEnvelope
	require.NoError(t, proto.Unmarshal(msg.Data, &e))
	require.NoError(t, protovalidate.Validate(&e))
	require.Equal(t, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT, e.GetKind())
	require.Equal(t, "node_down", e.GetReason())
	require.Equal(t, s.Node, e.GetNode())
	require.Equal(t, s.Epoch, e.GetEpoch())
	require.Equal(t, s.ConnectionID(), e.GetConnectionId())
	require.Equal(t, s.ProductKey, e.GetProductKey())
	require.Equal(t, s.DeviceName, e.GetDeviceName())
	require.Equal(t, s.TenantID.String(), e.GetTenantId())
	require.Equal(t, s.ProductID.String(), e.GetProductId())
	require.Equal(t, s.DeviceID.String(), e.GetDeviceId())
	require.Equal(t, s.MQTTVersion, e.GetProperties()["mqtt.version"])
	require.Equal(t, expires, e.GetReceiveTime().AsTime())
	require.Empty(t, e.GetRemoteAddr())
	require.Equal(t, e.GetMid(), msg.Header.Get(mq.HeaderMsgID))
}

// checkReaperBatch 模拟在信封发出与收到确认之间发生同节点或异节点重连。
func checkReaperBatch(t *testing.T, reg *Registry) {
	ctx := t.Context()
	const node = "connector-race"
	current, same, moved, missing := freshSession(t), freshSession(t), freshSession(t), freshSession(t)
	current.Node, same.Node, moved.Node = node, node, node
	current.Epoch, same.Epoch, moved.Epoch = 200, 201, 202
	old := []biz.Session{current, same, moved}
	same.Epoch++
	moved.Node = "connector-new"
	moved.Epoch++
	require.NoError(t, reg.Index(ctx, node, []biz.Key{current.Key, same.Key, moved.Key, missing.Key}))
	for _, s := range []*biz.Session{&current, &same, &moved} {
		require.NoError(t, reg.client.HSet(ctx, key(s.Key), encodeReaperSession(*s)).Err())
	}
	_, err := reg.ReleaseReaped(ctx, node, []biz.Session{current, moved}, nil)
	require.ErrorContains(t, err, "回收节点或代次不匹配")
	n, err := reg.ReleaseReaped(ctx, node, old, []biz.Key{missing.Key})
	require.NoError(t, err)
	require.Equal(t, 1, n)
	ids, err := reg.client.SMembers(ctx, session.NodeSessionsKey(node)).Result()
	require.NoError(t, err)
	require.Equal(t, []string{same.ClientID()}, ids)
	rows, err := reg.LookupMany(ctx, []biz.Key{current.Key, same.Key, moved.Key})
	require.NoError(t, err)
	require.False(t, rows[0].Found)
	require.Equal(t, same, rows[1].Session)
	require.Equal(t, moved, rows[2].Session)
	// 数据类型在查询和删除之间发生变化时，保留索引供后续重新判定。
	require.NoError(t, reg.client.Set(ctx, key(same.Key), "invalid", 0).Err())
	_, err = reg.ReleaseReaped(ctx, node, []biz.Session{same}, nil)
	require.Error(t, err)
	ids, err = reg.client.SMembers(ctx, session.NodeSessionsKey(node)).Result()
	require.NoError(t, err)
	require.Equal(t, []string{same.ClientID()}, ids)
}

// TestReaperRecovery 模拟登记成功后 Valkey 丢失全部数据或仅丢失索引所在分片的写入。
// 完成一次续租、对账后停止续租，让回收者通过真实选举与 JetStream 逐一补齐离线信封。
func TestReaperRecovery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		count   int
		cluster bool
	}{
		{"flush_all", 10, false},
		{"node_index", 100, true},
		{"session_index", 1_000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			reg, addr := openRegistry(t, tc.cluster)
			local := seedReaperRecovery(t, reg, tc.count)
			node := local[0].Node
			start := reg.clock.Now()
			issued, err := reg.Renew(ctx, node, start, 0, time.Minute)
			require.NoError(t, err)
			require.Positive(t, issued)
			switch tc.name {
			case "flush_all":
				// 管理操作仅由本用例创建的独立容器的默认用户执行，回收与重建仍走 connector ACL。
				admin := redis.NewClient(&redis.Options{Addr: addr.host})
				t.Cleanup(func() { require.NoError(t, admin.Close()) })
				require.NoError(t, admin.FlushAll(ctx).Err())
			case "node_index":
				require.NoError(t, reg.client.Del(ctx, session.NodeIndexKey()).Err())
			case "session_index":
				require.NoError(t, reg.client.Del(ctx, session.NodeSessionsKey(node)).Err())
			}
			issued, err = reg.Renew(ctx, node, start, issued, time.Minute)
			require.NoError(t, err)
			require.Positive(t, issued)
			restored := restoreReaperRecovery(t, reg, local)
			if tc.name == "flush_all" {
				require.Equal(t, tc.count, restored)
			} else {
				require.Zero(t, restored)
			}
			confirmReaperRecovery(t, reg, start, issued, local)
		})
	}
}

func seedReaperRecovery(t *testing.T, reg *Registry, count int) []biz.Session {
	t.Helper()
	ctx := t.Context()
	local := make([]biz.Session, count)
	for i := range local {
		local[i] = freshSession(t)
		local[i].Epoch = int64(i) + 100
	}
	for batch := range slices.Chunk(local, 500) {
		keys := make([]biz.Key, len(batch))
		pipe := reg.client.Pipeline()
		for i := range batch {
			s := &batch[i]
			keys[i] = s.Key
			pipe.HSet(ctx, key(s.Key), encodeReaperSession(*s))
			pipe.Set(ctx, session.EpochKey(s.ProductKey, s.DeviceName), s.Epoch, 30*24*time.Hour)
		}
		require.NoError(t, reg.Index(ctx, batch[0].Node, keys))
		_, err := pipe.Exec(ctx)
		require.NoError(t, err)
	}
	return local
}

func restoreReaperRecovery(t *testing.T, reg *Registry, local []biz.Session) int {
	t.Helper()
	ctx := t.Context()
	restored := 0
	for batch := range slices.Chunk(local, 500) {
		keys := make([]biz.Key, len(batch))
		for i := range batch {
			keys[i] = batch[i].Key
		}
		require.NoError(t, reg.Index(ctx, batch[0].Node, keys))
		missing, err := reg.Mismatches(ctx, batch)
		require.NoError(t, err)
		for i := range missing {
			state, err := reg.Reconcile(ctx, missing[i])
			require.NoError(t, err)
			require.Equal(t, biz.Restored, state)
			restored++
		}
		rows, err := reg.LookupMany(ctx, keys)
		require.NoError(t, err)
		require.Len(t, rows, len(batch))
		for i := range rows {
			require.Equal(t, batch[i], rows[i].Session)
		}
	}
	n, err := reg.client.SCard(ctx, session.NodeSessionsKey(local[0].Node)).Result()
	require.NoError(t, err)
	require.EqualValues(t, len(local), n)
	return restored
}

func confirmReaperRecovery(t *testing.T, reg *Registry, start time.Time, issued int64, local []biz.Session) {
	t.Helper()
	ctx := t.Context()
	cfg := conf.DefaultConfig().Reaper
	cfg.Interval = 25 * time.Millisecond
	const ttl = 150 * time.Millisecond
	stream, metrics := startReaper(t, reg, cfg, ttl)
	node := local[0].Node
	issued, err := reg.Renew(ctx, node, start, issued, ttl)
	require.NoError(t, err)
	require.Positive(t, issued)
	score, err := reg.client.ZScore(ctx, session.NodeIndexKey(), node).Result()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := reg.client.ZScore(ctx, session.NodeIndexKey(), node).Result()
		return errors.Is(err, redis.Nil) && promtest.ToFloat64(metrics.Reaped) == float64(len(local))
	}, 15*time.Second, 25*time.Millisecond)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, len(local), info.State.Msgs)
	want := make(map[string]struct{}, len(local))
	for i := range local {
		want[local[i].ConnectionID()] = struct{}{}
	}
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		require.NoError(t, err)
		var e eventv1.UplinkEnvelope
		require.NoError(t, proto.Unmarshal(msg.Data, &e))
		require.Equal(t, "node_down", e.GetReason())
		require.Equal(t, node, e.GetNode())
		require.Equal(t, time.UnixMilli(int64(score)).UTC(), e.GetReceiveTime().AsTime())
		require.Contains(t, want, e.GetConnectionId())
		delete(want, e.GetConnectionId())
	}
	require.Empty(t, want)
}
