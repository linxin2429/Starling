//go:build e2e

package connector

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

func TestGatewayUplink(t *testing.T) {
	l := prepare(t, small, 1)
	ctx := t.Context()
	api := l.api(ctx, t, "load_a")
	model, err := assets.Model("json4")
	require.NoError(t, err)
	var product productv1.Product
	require.NoError(t, api.call(ctx, "products", &productv1.Product{
		NodeType: productv1.NodeType_NODE_TYPE_GATEWAY, DisplayName: "C11-" + idgen.Compact(idgen.New())[:16],
		DataFormat: productv1.DataFormat_DATA_FORMAT_ALINK_JSON,
	}, &product))
	path := product.GetName()
	var draft productv1.ThingModelDraft
	require.NoError(t, api.call(ctx, path+"/thingModelDraft:import",
		&productv1.ImportThingModelDraftRequest{Content: string(model)}, &draft))
	var version productv1.ThingModelVersion
	require.NoError(t, api.call(ctx, path+"/thingModelDraft:publish",
		&productv1.PublishThingModelDraftRequest{Etag: draft.GetEtag()}, &version))
	require.NoError(t, api.call(ctx, path+":publish", &productv1.PublishProductRequest{}, &product))
	var created devicev1.CreateDeviceResponse
	require.NoError(t, api.call(ctx, "devices", &devicev1.Device{Product: path, DeviceName: "gateway-c11"}, &created))
	d := Device{ProductKey: product.GetProductKey(), Name: created.GetDevice().GetDeviceName(), secret: created.GetDeviceSecret()}
	client, err := l.pool.Connect(ctx, l.nodes[0].Address, d, 0)
	require.NoError(t, err)
	defer client.Close(ctx, false)
	lat := runTraffic(ctx, t, []*Client{client}, 500, 5000, time.Now().Add(100*time.Millisecond))
	require.Less(t, percentile(lat, 99), 100*time.Millisecond)
}

func TestNoisyNeighbor(t *testing.T) {
	const count = 49
	l := prepare(t, small, 700+count)
	l.devices = l.devices[700:]
	ctx := t.Context()
	clients, err := connect(ctx, l, count, func(int) int { return 0 }, 300)
	require.NoError(t, err)
	defer closeAll(context.WithoutCancel(ctx), clients, false, 300)
	normal, noisy := clients[:count-1], clients[count-1]
	base := runTraffic(ctx, t, normal, 20, 20, time.Now().Add(100*time.Millisecond))
	start := time.Now().Add(100 * time.Millisecond)
	flood, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- noisy.Ack(flood, 1)
		stop()
	}()
	sent := make(chan int, 1)
	go func() {
		count := 0
		defer func() { sent <- count }()
		for i := range 240 {
			if wait(flood, time.Until(start.Add(time.Duration(i)*time.Millisecond))) != nil || noisy.Publish(flood, 0) != nil {
				return
			}
			count++
		}
	}()
	impacted := runTraffic(ctx, t, normal, 20, 20, start)
	err = <-done
	require.Greater(t, <-sent, 100, "流量不足以触发封禁")
	status, ok := errors.AsType[*Status](err)
	require.True(t, ok, "未收到限流断开码: %v", err)
	require.Equal(t, &Status{Packet: "DISCONNECT", Code: 0x96}, status)
	delta := percentile(impacted, 99) - percentile(base, 99)
	t.Logf("单设备每秒 1000 条直至断开，同节点其余 %d 台 P99 增量 %v", len(normal), delta)
	require.Less(t, delta, 50*time.Millisecond)
	unexpected, err := l.pool.Connect(ctx, l.nodes[1].Address, l.devices[count-1], count-1)
	if unexpected != nil {
		_ = unexpected.Close(ctx, true)
	}
	refused, ok := errors.AsType[*Status](err)
	require.True(t, ok, "被封禁的设备不应在其他节点上线")
	require.Equal(t, &Status{Packet: "CONNACK", Code: 0x9f}, refused)
}

func TestInflightAndQoS0(t *testing.T) {
	const perClass, burst = 80, 40
	l := prepare(t, small, 1000+perClass*2)
	l.devices = l.devices[1000:]
	ctx := t.Context()
	cs, err := connect(ctx, l, len(l.devices), func(int) int { return 0 }, 300)
	require.NoError(t, err)
	defer closeAll(context.WithoutCancel(ctx), cs, true, 0)
	l.connections(ctx, t, len(cs), 0)
	before, err := l.nodes[0].Metrics(ctx)
	require.NoError(t, err)
	require.Zero(t, before.Inflight)
	err = pipeline.WithConnectorFault(ctx, l.name, "pause", []string{"nats", "nats-2", "nats-3"}, func(ctx context.Context) error {
		start := time.Now()
		// 网络层停顿时保留既有套接字，让发布器真实积压，不能以立即拨号失败冒充在途饱和。
		// 在途指标合计了独立的 QoS1 和 QoS0 名额。先观察 QoS1 的上限，再叠加 QoS0。
		if err := publishBurst(ctx, cs[:perClass], burst, true); err != nil {
			return err
		}
		require.Eventually(t, func() bool {
			sample, err := l.nodes[0].Metrics(ctx)
			return err == nil && sample.Inflight == 2048
		}, 4*time.Second, 20*time.Millisecond, "未触及 2048 节点在途上限")
		peakAt := time.Since(start)
		if err := publishBurst(ctx, cs[perClass:], burst, false); err != nil {
			return err
		}
		if err := parallel(ctx, perClass, perClass, 0, func(ctx context.Context, i int) error {
			for n := range burst {
				err := cs[i].Ack(ctx, uint16(n+1))
				if err == nil {
					return errors.New("NATS 停顿期间发生肯定确认")
				}
				status, ok := errors.AsType[*Status](err)
				if !ok || status.Packet != "PUBACK" || status.Code != 0x83 {
					return fmt.Errorf("意外的失败确认: %w", err)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if err := wait(ctx, time.Until(start.Add(30*time.Second))); err != nil {
			return err
		}
		current, err := l.nodes[0].Metrics(ctx)
		if err != nil {
			return err
		}
		if before.Committed != current.Committed {
			return errors.New("停顿期间出现提交成功")
		}
		if current.Rejected-before.Rejected < perClass*burst*2 {
			return errors.New("未计全 QoS0 和 QoS1 故障结果")
		}
		t.Logf("QoS0 与 QoS1 各 %d 条，%v 触及在途上限，停顿 30s 无成功确认", perClass*burst, peakAt)
		return nil
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		m, err := l.nodes[0].Metrics(ctx)
		return err == nil && m.Inflight == 0
	}, 30*time.Second, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		return cs[0].Publish(ctx, 100) == nil && cs[0].Ack(ctx, 100) == nil
	}, 30*time.Second, time.Second, "恢复后应能继续上报")
}

func publishBurst(ctx context.Context, clients []*Client, count int, confirmed bool) error {
	var writes errgroup.Group
	for _, c := range clients {
		writes.Go(func() error {
			for n := range count {
				id := uint16(0)
				if confirmed {
					id = uint16(n + 1)
				}
				if err := c.Publish(ctx, id); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return writes.Wait()
}
