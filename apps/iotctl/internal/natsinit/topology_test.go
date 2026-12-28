package natsinit_test

import (
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestP3CheckInventoryBeforeWrites(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	old := testPlan()
	_, err := natsinit.Init(ctx, js, 1, old)
	require.NoError(t, err)
	_, err = js.Publish(ctx, mq.UplinkSubject(1), []byte("P2"))
	require.NoError(t, err)
	p := activationPlan(t)
	p.Partitions--
	p.DomainMaxBytes++
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "计划外")
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "计划外")
	require.NoFileExists(t, p.P3.BaselinePath+".pending")
	stream, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	require.Equal(t, old.DomainMaxBytes, stream.CachedInfo().Config.MaxBytes)
	_, err = js.Stream(ctx, mq.StreamProcGuard)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
}

func TestP3SinkTopology(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := activationPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	without := p
	without.P3.SinkGroups = ""
	_, err = natsinit.Init(ctx, js, 1, without)
	require.ErrorContains(t, err, "计划外")
	_, err = natsinit.Status(ctx, js, without)
	require.ErrorContains(t, err, "计划外")
	const name = "SINK_default"
	s, err := js.Stream(ctx, name)
	require.NoError(t, err)
	_, err = js.Publish(ctx, "sink.0190f3c27a4b7c3d8e5f0123456789ab.target", []byte("event"))
	require.NoError(t, err)
	require.NoError(t, js.DeleteStream(ctx, name))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	_, err = js.Stream(ctx, name)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	_, err = js.CreateStream(ctx, s.CachedInfo().Config)
	require.NoError(t, err)
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "已重建")
}

func TestP3CheckConsumerIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := activationPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	const stream, name = "EVENTS_0", "rule-eval"
	legacy := jetstream.ConsumerConfig{Durable: "device-status", FilterSubject: "iot.evt.*.status.>", AckPolicy: jetstream.AckExplicitPolicy}
	_, err = js.CreateConsumer(ctx, stream, legacy)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, p)
	require.NoError(t, err)
	legacy.Durable = "unregistered"
	_, err = js.CreateConsumer(ctx, stream, legacy)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "未登记")
	require.NoError(t, js.DeleteConsumer(ctx, stream, legacy.Durable))
	current, err := js.Consumer(ctx, stream, name)
	require.NoError(t, err)
	cfg := current.CachedInfo().Config
	source, err := js.Stream(ctx, stream)
	require.NoError(t, err)
	paused, err := source.PauseConsumer(ctx, name, time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	require.True(t, paused.Paused)
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "暂停")
	require.NoError(t, js.DeleteConsumer(ctx, stream, name))
	_, err = js.CreateConsumer(ctx, stream, cfg)
	require.NoError(t, err)
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "已重建")
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "已重建")
}

func TestP3TopologyMissing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	js := newJetStream(t)
	p := activationPlan(t)
	_, err := natsinit.Init(ctx, js, 1, p)
	require.NoError(t, err)
	path := p.P3.BaselinePath + ".topology"
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, append(original, '\n'), 0o600))
	_, err = natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "格式")
	require.NoError(t, os.WriteFile(path, []byte("{}"), 0o600))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorContains(t, err, "损坏")
	require.NoError(t, os.Remove(path))
	_, err = natsinit.Init(ctx, js, 1, p)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoFileExists(t, path)
}
