package publisher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	framelog "github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// lossy 模拟服务端已写入、确认却丢失的尝试，并记录每次发送的编号与字节。
type lossy struct {
	Async
	lose atomic.Int32
	sent chan *nats.Msg
}

func (p *lossy) PublishMsgAsync(ctx context.Context, msg *nats.Msg, opts ...mq.PubOption) (*mq.PubFuture, error) {
	p.sent <- msg
	if p.lose.Add(-1) < 0 {
		return p.Async.PublishMsgAsync(ctx, msg, opts...)
	}
	f, err := p.Async.PublishMsgAsync(ctx, msg)
	if err != nil {
		return nil, err
	}
	<-f.Done()
	if _, err := f.Result(); err != nil {
		return nil, err
	}
	return nil, errors.New("确认丢失")
}

type frameBus struct {
	conn    *mq.Conn
	client  *lossy
	frames  *Frames
	parts   *uplink.Partitions
	service *uplink.Service
	reg     *prometheus.Registry
	metrics *telemetry.Metrics
	log     *telemetry.Logger
}

const framePartitions = 2

func newFrameBus(t *testing.T, maxBytes int64) *frameBus {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.NATS.Servers, cfg.NATS.User, cfg.NATS.Partitions = []string{mqtest.RunServer(t)}, "", framePartitions
	conn, err := mq.Connect(t.Context(), cfg.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	small := mq.StreamOptions{MaxBytes: 1 << 20}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(),
		mq.TelemetryStreams(framePartitions, mq.StreamOptions{MaxBytes: maxBytes}, small, small, small)...))
	reg, clk := prometheus.NewRegistry(), clock.Real()
	b := &frameBus{
		conn: conn, reg: reg, metrics: telemetry.New(reg), log: telemetry.NewLogger(slog.New(slog.DiscardHandler), clk),
		client: &lossy{Async: mq.NewPublisher(conn, mq.PublisherOptions{Service: conf.Name}), sent: make(chan *nats.Msg, 64)},
	}
	b.frames = NewFrames(b.client, clk, b.log, framelog.NewMetrics(reg))
	tasks := biz.NewTasks()
	t.Cleanup(tasks.Stop)
	cfg.Uplink.CommitTimeout = 2 * time.Second
	b.parts = uplink.NewPartitions(framePartitions, cfg.ConnEvents, cfg.Uplink.StallAfter, clk, b.metrics)
	b.service = uplink.New(cfg.Uplink, b.parts, New(b.client, framePartitions, clk, b.log), clk, tasks, b.metrics,
		uplink.WithFrames(b.frames))
	for p := range framePartitions {
		b.parts.SetFraming(p, true)
	}
	return b
}

func telemetryEnvelope(name string) *biz.Envelope {
	s := biz.Session{
		Device: biz.Device{
			Key:      biz.Key{ProductKey: "Product0001", DeviceName: "device-1"},
			TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(),
		},
		Node: "mqtt-0", Epoch: 1, MQTTVersion: "5", RemoteAddr: "192.0.2.1:1024",
	}
	e := biz.NewEnvelope(s, biz.PublishEvent, time.Now())
	e.Message = biz.Message{
		Topic: "/sys/Product0001/device-1/thing/property/post", Payload: []byte(name), QoS: 1, Received: e.Message.Received,
	}
	return e
}

// stored 按次序返回两个分区原始日志中的全部信封。
func (b *frameBus) stored(t *testing.T) (envelopes []*eventv1.UplinkEnvelope, frames int) {
	t.Helper()
	for p := range framePartitions {
		stream, err := b.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetryRaw, p))
		require.NoError(t, err)
		info, err := stream.Info(t.Context())
		require.NoError(t, err)
		for seq := info.State.FirstSeq; info.State.Msgs > 0 && seq <= info.State.LastSeq; seq++ {
			raw, err := stream.GetMsg(t.Context(), seq)
			require.NoError(t, err)
			f, err := framelog.DecodeUplink(&mq.Message{Subject: raw.Subject, Header: raw.Header, Data: raw.Data})
			require.NoError(t, err)
			require.Empty(t, raw.Header.Get(mq.HeaderTenant), "一帧含多个租户，不带 ce-tenant")
			frames++
			for _, entry := range f.GetEntries() {
				var e eventv1.UplinkEnvelope
				require.NoError(t, proto.Unmarshal(entry.GetEnvelope(), &e))
				require.Equal(t, p, mq.Partition(uuid.MustParse(e.GetDeviceId()), framePartitions))
				envelopes = append(envelopes, &e)
			}
		}
	}
	return envelopes, frames
}

func (b *frameBus) publish(t *testing.T, events ...*biz.Envelope) []biz.Ack {
	t.Helper()
	acks := make(chan biz.Ack, len(events))
	stream := b.service.NewStream()
	for _, e := range events {
		require.Equal(t, biz.Queued, stream.Submit(t.Context(), e, func(a biz.Ack) { acks <- a }).Result)
	}
	out := make([]biz.Ack, len(events))
	for i := range out {
		select {
		case out[i] = <-acks:
		case <-time.After(20 * time.Second):
			t.Fatal("没有收到结果")
		}
	}
	return out
}

func TestFramesStoreEnvelopes(t *testing.T) {
	t.Parallel()
	b := newFrameBus(t, 1<<30)
	events := make([]*biz.Envelope, 40)
	want := map[string]string{}
	for i := range events {
		events[i] = telemetryEnvelope(fmt.Sprintf("value-%d", i))
		want[events[i].ID.String()] = string(events[i].Message.Payload)
	}
	for _, ack := range b.publish(t, events...) {
		require.Equal(t, biz.Committed, ack.Result)
	}
	envelopes, count := b.stored(t)
	got := map[string]string{}
	for _, e := range envelopes {
		got[e.GetMid()] = string(e.GetPayload())
		require.Equal(t, "Product0001", e.GetProductKey())
	}
	require.Equal(t, want, got)
	require.Len(t, envelopes, len(events))
	require.Less(t, count, len(events), "同一分区的上报合成一帧")
	n, err := testutil.GatherAndCount(b.reg, "iot_telemetry_frame_records", "iot_telemetry_frame_bytes")
	require.NoError(t, err)
	require.Equal(t, 2, n)
}

// 已写入但确认丢失时重发同一帧，由去重窗口吸收，原始日志中仍只有一份（模型 Frame 的 Rebuild）。
func TestFramesRetryKeepsIdentity(t *testing.T) {
	t.Parallel()
	b := newFrameBus(t, 1<<30)
	b.client.lose.Store(2)
	event := telemetryEnvelope("value")
	require.Equal(t, biz.Committed, b.publish(t, event)[0].Result)
	require.Len(t, b.client.sent, 3)
	first := <-b.client.sent
	require.NotEmpty(t, first.Header.Get(mq.HeaderMsgID))
	for range 2 {
		next := <-b.client.sent
		require.Equal(t, first.Header, next.Header)
		require.Equal(t, first.Data, next.Data)
	}
	envelopes, count := b.stored(t)
	require.Equal(t, 1, count)
	require.Equal(t, event.ID.String(), envelopes[0].GetMid())
}

func TestFramesStreamFull(t *testing.T) {
	t.Parallel()
	b := newFrameBus(t, 1)
	start := time.Now()
	require.Equal(t, biz.Unavailable, b.publish(t, telemetryEnvelope("value"))[0].Result)
	require.GreaterOrEqual(t, time.Since(start), 1500*time.Millisecond, "写满时在提交时限内重试")
	envelopes, _ := b.stored(t)
	require.Empty(t, envelopes)
	require.Equal(t, 1.0, testutil.ToFloat64(b.metrics.Frames.WithLabelValues("unavailable")))
}

func TestFramesEncode(t *testing.T) {
	t.Parallel()
	b := &Frames{}
	event := telemetryEnvelope("value")
	entry, err := b.Encode(t.Context(), event)
	require.NoError(t, err)
	require.Empty(t, entry.Traceparent)
	for flags, want := range map[trace.TraceFlags]string{
		0: "", trace.FlagsSampled: "00-01000000000000000000000000000000-0200000000000000-01",
	} {
		ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: flags,
		}))
		entry, err = b.Encode(ctx, event)
		require.NoError(t, err)
		require.Equal(t, want, entry.Traceparent, "只携带被采样的追踪")
	}
	event.Session.TenantID = uuid.Nil
	event.Session.Node = strings.Repeat("n", 1024)
	_, err = b.Encode(t.Context(), event)
	require.ErrorIs(t, err, biz.ErrInvalidEnvelope)
}

func TestFramesSealTooLarge(t *testing.T) {
	t.Parallel()
	log := telemetry.NewLogger(slog.New(slog.DiscardHandler), clock.Real())
	frames := NewFrames(nil, clock.Real(), log, framelog.NewMetrics(nil))
	_, err := frames.Seal(t.Context(), 0, make([]biz.FrameEntry, framelog.MaxEntries+1))
	require.ErrorIs(t, err, framelog.ErrTooLarge)
}

func TestSwitch(t *testing.T) {
	t.Parallel()
	b := newFrameBus(t, 1<<20)
	ctx := t.Context()
	js := b.conn.JetStream()
	clk := clock.NewFake(time.Unix(100, 0))
	state := make(map[int]bool)
	sw := NewSwitch(framelog.NewState(b.conn, uuid.Nil), framePartitions,
		func(p int, on bool) { state[p] = on }, clk, b.log, b.metrics)
	open := func() []bool { sw.Refresh(ctx); return []bool{state[0], state[1]} }
	require.Equal(t, []bool{false, false}, open(), "没有设置过时关闭")
	set := func(value string) {
		_, err := js.Publish(ctx, "$KV."+mq.BucketTelemetry+".switch", []byte(value))
		require.NoError(t, err)
	}
	set(`{"source_epoch":"","partitions":[1,7,-1,1]}`)
	require.Equal(t, []bool{false, true}, open(), "忽略越界的分区")
	require.Equal(t, 1.0, testutil.ToFloat64(b.metrics.FramingPartitions))

	// 暂时读不到时沿用上次的结果，并反映距上次读取的时间。
	good := sw.source
	sw.source = failing{errors.New("KV 切主")}
	clk.Advance(30 * time.Second)
	require.Equal(t, []bool{false, true}, open())
	require.Equal(t, 30.0, testutil.ToFloat64(b.metrics.SwitchAge))
	sw.source = good

	set(`{"source_epoch":"","partitions":[]}`)
	require.Equal(t, []bool{false, false}, open())
	require.Zero(t, testutil.ToFloat64(b.metrics.SwitchAge))
	set(`{"source_epoch":"","partitions":[0]}`)
	require.Equal(t, []bool{true, false}, open())
	require.NoError(t, js.DeleteStream(ctx, mq.StreamTelemetryState))
	require.Equal(t, []bool{false, false}, open(), "状态流不存在时关闭")

	fresh := NewSwitch(failing{errors.New("KV 不可用")}, framePartitions,
		func(int, bool) { t.Error("首次读取失败时不能改变开关") }, clk, b.log, b.metrics)
	fresh.Refresh(ctx)
	fresh = NewSwitch(framelog.NewState(b.conn, uuid.Nil), framePartitions,
		func(p int, on bool) { state[p] = on }, clk, b.log, b.metrics)
	state[0] = true
	fresh.Refresh(ctx)
	require.False(t, state[0])
}

type failing struct{ err error }

func (f failing) Switch(context.Context) (framelog.Switch, uint64, error) {
	return framelog.Switch{}, 0, f.err
}

func TestSwitchRun(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(100, 0))
	reads := make(chan struct{}, 4)
	sw := NewSwitch(counting(reads), 1, func(int, bool) {}, clk, nil, telemetry.New(prometheus.NewRegistry()))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- sw.Run(ctx) }()
	for range 2 {
		require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
		clk.Advance(switchInterval)
		<-reads
	}
	cancel()
	require.NoError(t, <-done)
}

type counting chan struct{}

func (c counting) Switch(context.Context) (framelog.Switch, uint64, error) {
	c <- struct{}{}
	return framelog.Switch{}, 0, nil
}
