//go:build e2e

package connector

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

// series 在同一连接按计划时刻发包。记录的是实际写出至收到 PUBACK 的时延，
// 同时限制发送窗口，避免等待某一条确认时把余下的计划整体推迟。
func series(ctx context.Context, c *Client, start time.Time, interval time.Duration, count int) ([]time.Duration, error) {
	g, ctx := errgroup.WithContext(ctx)
	sent := make(chan time.Time, 31)
	latency := make([]time.Duration, count)
	g.Go(func() error {
		for i := range count {
			if err := wait(ctx, time.Until(start.Add(time.Duration(i)*interval))); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case sent <- time.Now():
			}
			if err := c.Publish(ctx, uint16(i+1)); err != nil {
				return err
			}
		}
		return nil
	})
	g.Go(func() error {
		for i := range count {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case at := <-sent:
				if err := c.Ack(ctx, uint16(i+1)); err != nil {
					return err
				}
				latency[i] = time.Since(at)
			}
		}
		return nil
	})
	return latency, g.Wait()
}

func runTraffic(ctx context.Context, t *testing.T, cs []*Client, perSecond, count int, start time.Time) []time.Duration {
	t.Helper()
	interval := time.Second / time.Duration(perSecond)
	latency := make([]time.Duration, count*len(cs))
	require.NoError(t, parallel(ctx, len(cs), len(cs), 0, func(ctx context.Context, i int) error {
		at := start.Add(interval * time.Duration(i) / time.Duration(len(cs)))
		result, err := series(ctx, cs[i], at, interval, count)
		copy(latency[i*count:], result)
		return err
	}))
	t.Logf("收到 %d 条有序肯定确认，%.0f 条/秒，P50=%v，P99=%v", len(latency),
		float64(len(latency))/time.Since(start).Seconds(), percentile(latency, 50), percentile(latency, 99))
	return latency
}

type partition struct {
	stream jetstream.Stream
	before uint64
}

func capture(ctx context.Context, t *testing.T) []partition {
	t.Helper()
	nc, err := Bus()
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	parts := make([]partition, 8)
	for i, name := range mq.UplinkStreamNames(len(parts)) {
		stream, err := js.Stream(ctx, name)
		require.NoError(t, err)
		info := stream.CachedInfo()
		require.Equal(t, 3, info.Config.Replicas)
		require.NotNil(t, info.Cluster)
		require.Len(t, info.Cluster.Replicas, 2)
		for _, peer := range info.Cluster.Replicas {
			require.True(t, peer.Current)
			require.False(t, peer.Offline)
		}
		parts[i] = partition{stream, info.State.LastSeq}
	}
	return parts
}

type accepted struct {
	mu      sync.Mutex
	pending map[string]int32
	mids    map[string]bool
}

func (a *accepted) check(msg *jetstream.RawStreamMsg) error {
	var env eventv1.UplinkEnvelope
	if err := proto.Unmarshal(msg.Data, &env); err != nil {
		return err
	}
	if env.GetKind() != eventv1.UplinkKind_UPLINK_KIND_PUBLISH {
		return nil
	}
	req, err := alink.ParseRequest(env.GetPayload())
	if err != nil {
		return err
	}
	var payload struct {
		Seq int `json:"seq"`
	}
	if err := json.Unmarshal(req.Params, &payload); err != nil {
		return err
	}
	key := fmt.Sprintf("%s.%s/%d", env.GetProductKey(), env.GetDeviceName(), payload.Seq)
	mid := env.GetMid()
	if !validMid(mid, msg.Header) {
		return fmt.Errorf("上行 %s 的 mid 与 NATS 头不一致", key)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	qos, ok := a.pending[key]
	if !ok || a.mids[mid] || qos != env.GetQos() {
		return fmt.Errorf("上行 %s 重复或 QoS 错误", key)
	}
	delete(a.pending, key)
	a.mids[mid] = true
	return nil
}

func verifyCommits(ctx context.Context, t *testing.T, parts []partition, devices []Device, count int) {
	t.Helper()
	a := &accepted{pending: make(map[string]int32, len(devices)*count+1), mids: make(map[string]bool)}
	for _, d := range devices {
		for i := range count {
			a.pending[fmt.Sprintf("%s/%d", d.ID(), i+1)] = 1
		}
	}
	a.pending[devices[0].ID()+"/65535"] = 2
	require.NoError(t, parallel(ctx, len(parts), len(parts), 0, func(ctx context.Context, i int) error {
		p := parts[i]
		info, err := p.stream.Info(ctx)
		if err != nil {
			return err
		}
		n := info.State.LastSeq - p.before
		return parallel(ctx, int(n), 4, 0, func(ctx context.Context, j int) error {
			msg, err := p.stream.GetMsg(ctx, p.before+1+uint64(j))
			if err != nil {
				return err
			}
			return a.check(msg)
		})
	}))
	require.Len(t, a.pending, 0, "有已确认上行未进入三副本 UPLINK")
	t.Logf("核对 %d 个应答对应的唯一持久化 mid", len(a.mids))
}

func qos2(ctx context.Context, c *Client) error {
	body, err := alink.EncodeRequest(alink.Request{ID: idgen.Compact(idgen.New()), NoReply: true, Params: []byte(`{"seq":65535}`)})
	if err != nil {
		return err
	}
	p := &packets.Publish{
		QoS: 2, PacketID: 65535, Properties: &packets.Properties{}, Payload: body,
		Topic: topic.Build(topic.KindPropertyPost, c.device.ProductKey, c.device.Name, ""),
	}
	if err := c.write(ctx, p); err != nil {
		return err
	}
	first, err := c.read(ctx)
	if err != nil {
		return err
	}
	rec, ok := first.Content.(*packets.Pubrec)
	if !ok || rec.ReasonCode >= 0x80 || rec.PacketID != p.PacketID {
		return errors.New("未收到成功 PUBREC")
	}
	if err := c.write(ctx, &packets.Pubrel{PacketID: p.PacketID, Properties: &packets.Properties{}}); err != nil {
		return err
	}
	final, err := c.read(ctx)
	if err != nil {
		return err
	}
	comp, ok := final.Content.(*packets.Pubcomp)
	if !ok || comp.ReasonCode >= 0x80 || comp.PacketID != p.PacketID {
		return errors.New("未收到成功 PUBCOMP")
	}
	return nil
}

func TestSingleNodeCommit(t *testing.T) {
	const devices, count = 520, 200
	l := prepare(t, small, devices)
	ctx := t.Context()
	clients, err := connect(ctx, l, devices, func(int) int { return 0 }, 350)
	require.NoError(t, err)
	defer closeAll(context.WithoutCancel(ctx), clients, false, 350)
	l.connections(ctx, t, devices, 0)
	// UPLINK 是 WorkQueue，消费即删除。仅在独立测试项目暂停两个消费者，核对后恢复。
	err = pipeline.WithConnectorFault(ctx, l.name, "stop", []string{"processor"}, func(ctx context.Context) error {
		parts := capture(ctx, t)
		start := time.Now().Add(500 * time.Millisecond)
		lat := runTraffic(ctx, t, clients, 20, count, start)
		throughput := float64(len(lat)) / time.Since(start).Seconds()
		require.NoError(t, qos2(ctx, clients[0]))
		verifyCommits(ctx, t, parts, l.devices, count)
		require.GreaterOrEqual(t, throughput, 10000.0)
		require.Less(t, percentile(lat, 99), 100*time.Millisecond)
		return nil
	})
	require.NoError(t, err)
}
