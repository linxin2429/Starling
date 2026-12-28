//go:build e2e

// Package connector_test 在隔离的 SIM-6 项目中核对接入故障与恢复。
package connector_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/connector"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

const scenario = "p2-baseline-10k"

type lab struct {
	nodes   []connector.Node
	pool    *connector.Pool
	devices []connector.Device
	db      *redis.Client
}

func prepare(t *testing.T) *lab {
	t.Helper()
	return prepareRange(t, scenario, 6000, 8000)
}

func prepareRange(t *testing.T, name string, start, end int) *lab {
	t.Helper()
	require.Equal(t, "load", os.Getenv("IOT_TEST_SUITE"), "需要隔离压测项目")
	f, err := pipeline.Prepare(t.Context(), name)
	require.NoError(t, err)
	nodes, err := connector.Nodes()
	require.NoError(t, err)
	for _, n := range nodes {
		m, err := n.Metrics(t.Context())
		require.NoError(t, err)
		require.Zero(t, m.Connections, "接入专项不能与其他负载同时运行")
	}
	pool, err := connector.NewPool()
	require.NoError(t, err)
	ds, err := connector.Devices(f)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(ds), end)
	port, err := connector.Port("IOT_VALKEY_PORT", 6379)
	require.NoError(t, err)
	db := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:" + port, Username: "connector",
		Password: os.Getenv("IOT_VALKEY_CONNECTOR_PASSWORD"), MaxRetries: -1,
	})
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.Ping(t.Context()).Err())
	return &lab{nodes, pool, ds[start:end], db}
}

func (l *lab) session(t *testing.T, d connector.Device) session.Session {
	t.Helper()
	fields, err := l.db.HGetAll(t.Context(), session.Key(d.ProductKey, d.Name)).Result()
	require.NoError(t, err)
	state, err := (session.DeviceKey{ProductKey: d.ProductKey, DeviceName: d.Name}).Decode(fields)
	require.NoError(t, err)
	return state
}

func (l *lab) open(ctx context.Context, t *testing.T, n connector.Node, i int) *connector.Client {
	t.Helper()
	c, err := l.pool.Connect(ctx, n.Address, l.devices[i], i)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.WithoutCancel(ctx), true) })
	return c
}

func (l *lab) members(ctx context.Context, skip int) (leader int, reaped float64, err error) {
	leader = -1
	for i, n := range l.nodes {
		if i == skip {
			continue
		}
		m, e := n.Metrics(ctx)
		if e != nil {
			return -1, 0, e
		}
		if m.IsLeader {
			if leader >= 0 {
				return -1, 0, errors.New("同时存在两个回收者领导者")
			}
			leader = i
		}
		reaped += m.Reaped
	}
	return leader, reaped, nil
}

func (l *lab) awaitReaped(ctx context.Context, t *testing.T, d connector.Device, old session.Session) {
	t.Helper()
	key := session.Key(d.ProductKey, d.Name)
	require.Eventually(t, func() bool {
		marker, err := l.db.Get(ctx, "iot:node:"+old.Node).Result()
		if err != nil || marker != "reaped" {
			return false
		}
		count, err := l.db.Exists(ctx, key, session.NodeSessionsKey(old.Node)).Result()
		if err != nil || count != 0 {
			return false
		}
		err = l.db.ZScore(ctx, session.NodeIndexKey(), old.Node).Err()
		return errors.Is(err, redis.Nil)
	}, 70*time.Second, 250*time.Millisecond, "缺少墓碑或残留旧会话")
}

func TestConnectorCrash(t *testing.T) {
	l := prepare(t)
	for i, role := range []string{"follower", "leader"} {
		t.Run(role, func(t *testing.T) {
			ctx := t.Context()
			var chosen int
			require.Eventually(t, func() bool {
				leader, _, err := l.members(ctx, -1)
				if err != nil || leader < 0 {
					return false
				}
				chosen = leader
				if role == "follower" {
					chosen = (leader + 1) % len(l.nodes)
				}
				return true
			}, 45*time.Second, 250*time.Millisecond)
			n := l.nodes[chosen]
			_ = l.open(ctx, t, n, i)
			old := l.session(t, l.devices[i])
			require.True(t, strings.HasPrefix(old.Node, n.Service+"-"))
			require.NoError(t, pipeline.WithConnectorFault(ctx, scenario, "kill", []string{n.Service}, func(ctx context.Context) error {
				// 保留一台未重连设备，另有设备验证其余节点仍能受理上线和上行。
				c := l.open(ctx, t, l.nodes[(chosen+1)%4], i+10)
				if err := c.Publish(ctx, 1); err != nil {
					return err
				}
				if err := c.Ack(ctx, 1); err != nil {
					return err
				}
				l.awaitReaped(ctx, t, l.devices[i], old)
				leader, _, err := l.members(ctx, chosen)
				if err != nil {
					return err
				}
				if leader < 0 {
					return errors.New("接管后无回收者领导者")
				}
				return c.Ping(ctx)
			}))
			replacement := l.open(ctx, t, n, i)
			current := l.session(t, l.devices[i])
			require.NotEqual(t, old.Node, current.Node)
			require.Greater(t, current.Epoch, old.Epoch)
			require.NoError(t, replacement.Ping(ctx))
		})
	}
}

func TestValkeyStop(t *testing.T) {
	l := prepare(t)
	ctx := t.Context()
	c := l.open(ctx, t, l.nodes[0], 20)
	before := l.session(t, l.devices[20])
	_, reaped, err := l.members(ctx, -1)
	require.NoError(t, err)
	err = pipeline.WithConnectorFault(ctx, scenario, "stop", []string{"valkey"}, func(ctx context.Context) error {
		t0 := time.Now()
		if err := wait(ctx, 20*time.Second); err != nil {
			return err
		}
		if err := c.Ping(ctx); err != nil {
			return err
		}
		rejected, err := l.pool.Connect(ctx, l.nodes[1].Address, l.devices[21], 21)
		if err == nil {
			_ = rejected.Close(ctx, true)
			return errors.New("Valkey 停机期间仍建立了新会话")
		}
		return wait(ctx, time.Until(t0.Add(time.Minute)))
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		m, err := l.nodes[0].Metrics(ctx)
		return err == nil && m.LeaseAge < 10
	}, 30*time.Second, 250*time.Millisecond)
	require.NoError(t, wait(ctx, 35*time.Second))
	require.NoError(t, c.Ping(ctx))
	after := l.session(t, l.devices[20])
	require.Equal(t, before.Node, after.Node)
	require.Equal(t, before.Epoch, after.Epoch)
	_, total, err := l.members(ctx, -1)
	require.NoError(t, err)
	require.Equal(t, reaped, total, "全体节点观察受阻期间不能误回收")
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func leaderService(t *testing.T, s session.Session) string {
	t.Helper()
	nc, err := connector.Bus()
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	name := mq.PartitionStreamName(mq.StreamUplink, mq.Partition(s.DeviceID, 8))
	stream, err := js.Stream(t.Context(), name)
	require.NoError(t, err)
	cluster := stream.CachedInfo().Cluster
	require.NotNil(t, cluster)
	require.Len(t, cluster.Replicas, 2)
	for _, r := range cluster.Replicas {
		require.True(t, r.Current)
		require.False(t, r.Offline)
	}
	require.True(t, slices.Contains([]string{"nats", "nats-2", "nats-3"}, cluster.Leader))
	return cluster.Leader
}

func waitForAck(ctx context.Context, c *connector.Client, until time.Time) error {
	for id := uint16(10); time.Now().Before(until); id++ {
		if err := c.Publish(ctx, id); err != nil {
			return err
		}
		err := c.Ack(ctx, id)
		if err == nil {
			return nil
		}
		status, ok := errors.AsType[*connector.Status](err)
		if !ok || status.Packet != "PUBACK" || status.Code != 0x83 {
			return err
		}
		if err := wait(ctx, 500*time.Millisecond); err != nil {
			return err
		}
	}
	return errors.New("上行提交未恢复")
}

func TestNATSStop(t *testing.T) {
	l := prepare(t)
	for i, kind := range []string{"leader", "all"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			c := l.open(ctx, t, l.nodes[i], 30+i)
			leader := leaderService(t, l.session(t, l.devices[30+i]))
			services := []string{leader}
			if kind == "all" {
				services = []string{"nats", "nats-2", "nats-3"}
			}
			err := pipeline.WithConnectorFault(ctx, scenario, "stop", services, func(ctx context.Context) error {
				until := time.Now().Add(30 * time.Second)
				if kind == "leader" {
					return waitForAck(ctx, c, until)
				}
				for id := uint16(1); time.Now().Before(until); id++ {
					if err := c.Publish(ctx, id); err != nil {
						return err
					}
					err := c.Ack(ctx, id)
					if err == nil {
						return errors.New("NATS 全部停止期间返回成功确认")
					}
					status, ok := errors.AsType[*connector.Status](err)
					if !ok || status.Packet != "PUBACK" || status.Code != 0x83 {
						return fmt.Errorf("未返回提交失败: %w", err)
					}
					if err := wait(ctx, 500*time.Millisecond); err != nil {
						return err
					}
				}
				return nil
			})
			require.NoError(t, err)
			require.NoError(t, waitForAck(ctx, c, time.Now().Add(time.Minute)))
		})
	}
}
