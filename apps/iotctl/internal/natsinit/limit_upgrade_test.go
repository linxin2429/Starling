package natsinit_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 旧版按业务次数设置服务端上限。初始化须原地取消，保留身份、投递位置和在途消息。
func TestServerLimitUpgrade(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := telemetryPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	type key struct{ stream, durable string }
	before := make(map[key]*jetstream.ConsumerInfo)
	for _, name := range []string{mq.StreamTasks, mq.StreamDomain, "EVENTS_0", mq.StreamTelemetryRetry} {
		s, e := js.Stream(ctx, name)
		require.NoError(t, e)
		list := s.ListConsumers(ctx)
		for info := range list.Info() {
			before[key{name, info.Name}] = info
		}
		require.NoError(t, list.Err())
	}
	require.Greater(t, len(before), 8)
	for k, info := range before {
		cfg := info.Config
		cfg.MaxDeliver = 1
		_, err = js.UpdateConsumer(ctx, k.stream, cfg)
		require.NoError(t, err)
	}
	_, err = js.Publish(ctx, mq.TaskSubject("rule", "publish"), []byte("x"))
	require.NoError(t, err)
	c, err := js.Consumer(ctx, mq.StreamTasks, "rule-task-publish")
	require.NoError(t, err)
	msg, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)

	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "服务端投递上限")
	for range 2 {
		_, err = natsinit.Init(ctx, js, 1, p)
		require.NoError(t, err)
		_, err = natsinit.Status(ctx, js, p)
		require.NoError(t, err)
	}
	for k, old := range before {
		got, e := js.Consumer(ctx, k.stream, k.durable)
		require.NoError(t, e)
		info := got.CachedInfo()
		require.Equal(t, old.Created, info.Created, k)
		want := old.Config
		want.MaxDeliver = mq.ServerMaxDeliver
		want.Metadata, info.Config.Metadata = nil, nil
		require.Equal(t, want, info.Config, k)
	}
	require.NoError(t, msg.Nak())
	again, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	meta, err := again.Metadata()
	require.NoError(t, err)
	require.Equal(t, uint64(2), meta.NumDelivered, "最后一次投递在途的消息仍能再次收到")
}
