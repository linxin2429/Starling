package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const patience = 20 * time.Second

// bench 是一个单分区的日志环境。写者共用同一个 NATS，各自有独立的流水线替身。
type bench struct {
	conn  *mq.Conn
	epoch uuid.UUID
	log   *telemetry.Log
	state *telemetry.State
	names map[string]string // mid → 上报名
	last  int64
}

func newBench(t *testing.T, limit int64) *bench {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers, cfg.Partitions = []string{mqtest.RunServer(t)}, 1
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	big := mq.StreamOptions{MaxBytes: 256 << 20}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(),
		mq.TelemetryRawStream(0, big), mq.TelemetryStream(0, mq.StreamOptions{MaxBytes: limit}),
		mq.TelemetryStateStream(big), mq.DLQStream(big)))
	b := &bench{conn: conn, epoch: idgen.New(), names: map[string]string{}}
	b.log, err = telemetry.NewLog(conn, "processor", "test", b.epoch, 1)
	require.NoError(t, err)
	b.state = telemetry.NewState(conn, b.epoch)
	return b
}

func (b *bench) entry(t *testing.T, name string) *eventv1.UplinkFrameEntry {
	t.Helper()
	e := &eventv1.UplinkEnvelope{
		Mid: idgen.NewString(), Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, TenantId: idgen.NewString(),
		ProductId: idgen.NewString(), DeviceId: idgen.NewString(), ProductKey: "Product1", DeviceName: "Meter1",
		Protocol: eventv1.Protocol_PROTOCOL_MQTT, Node: "connector-1", ConnectionId: "Product1.Meter1#1", Epoch: 1,
		Topic: "/sys/Product1/Meter1/thing/property/post", Payload: []byte(name), Qos: 1,
		ReceiveTime: timestamppb.New(time.Unix(1700000000, 0)),
	}
	b.names[e.Mid] = name
	return &eventv1.UplinkFrameEntry{
		Envelope: marshal(t, e), Traceparent: "00-7f55eac7dddb454981f24503d66c3141-0102030405060708-01",
	}
}

// raw 写入一个原始帧，每个名称一条上报。
func (b *bench) raw(t *testing.T, names ...string) {
	t.Helper()
	entries := make([]*eventv1.UplinkFrameEntry, len(names))
	for i, name := range names {
		entries[i] = b.entry(t, name)
	}
	b.publish(t, entries)
}

func (b *bench) publish(t *testing.T, entries []*eventv1.UplinkFrameEntry) {
	t.Helper()
	msg, err := telemetry.BuildUplink(t.Context(), mq.NewBuilder("connector", nil, nil), idgen.New(), 0, entries)
	require.NoError(t, err)
	_, err = b.conn.JetStream().PublishMsg(t.Context(), msg)
	require.NoError(t, err)
	b.last++
}

// frames 读取全部标准化帧，同时核对来源区间首尾相接（模型 Commit 的 Contiguous 与 Fixed）。
func (b *bench) frames(t *testing.T) []*eventv1.TelemetryFrame {
	t.Helper()
	s, err := b.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetry, 0))
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)
	var out []*eventv1.TelemetryFrame
	var prev telemetry.Source
	for seq := max(info.State.FirstSeq, 1); seq <= info.State.LastSeq; seq++ {
		m, err := s.GetMsg(t.Context(), seq)
		require.NoError(t, err)
		f, err := telemetry.DecodeFrame(&mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data})
		require.NoError(t, err)
		if seq > 1 && len(out) > 0 {
			require.True(t, telemetry.Contiguous(prev, f), "帧 %d", seq)
		}
		prev = telemetry.SourceOf(f.GetThrough())
		out = append(out, f)
	}
	return out
}

// outcome 汇总每条上报的结论，重复出现时测试失败。
func (b *bench) outcomes(t *testing.T) []string {
	t.Helper()
	var out []string
	seen := map[string]bool{}
	add := func(at, text string) {
		require.False(t, seen[at], "来源 %s 出现两次", at)
		seen[at] = true
		out = append(out, text)
	}
	for _, f := range b.frames(t) {
		for _, r := range f.GetRecords() {
			id, err := telemetry.ParseIdentity(r.GetEvent())
			require.NoError(t, err)
			add(fmt.Sprint(r.GetSequence(), ".", r.GetIndex()), b.names[id.MID.String()])
		}
		for _, o := range f.GetOutcomes() {
			add(fmt.Sprint(o.GetSequence(), ".", o.GetIndex()), o.GetReason())
		}
	}
	return out
}

// mark 返回来源位置中的原始帧序号，读取失败时返回 −1。它在轮询协程中调用，不能使用 require。
func (b *bench) mark() int64 {
	m, err := b.state.SourcePosition(context.Background(), 0)
	if err != nil {
		return -1
	}
	return m.Sequence
}

func (b *bench) logged() uint64 {
	bounds, err := b.log.Bounds(context.Background(), mq.StreamTelemetry, 0)
	if err != nil {
		return 0
	}
	return bounds.Last
}

// pipelineDouble 对每条上报产出一条事件，内容由写者名决定，两个写者的结果因此不同。
type pipelineDouble struct {
	mu       sync.Mutex
	writer   string
	settled  []string // 执行过提交后动作的上报
	assessed int
	down     error
	isolate  map[string]string
	padding  map[string]int
	hold     chan struct{} // 非空时提交后动作在此等待
	holding  bool
	computed func() // 每次计算结束时调用
	stuck    bool   // 为真时提交后动作一直等到超时
}

func (p *pipelineDouble) Assess(_ context.Context, envs []biz.Envelope) ([]biz.Assessment, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.assessed++
	if p.computed != nil {
		defer p.computed()
	}
	if p.down != nil {
		return nil, p.down
	}
	out := make([]biz.Assessment, len(envs))
	for i := range envs {
		e := &envs[i]
		if reason := p.isolate[string(e.Payload)]; reason != "" {
			out[i] = biz.Isolate(reason)
			continue
		}
		pad := make([]byte, p.padding[string(e.Payload)]) // 随机内容不能压缩
		if _, err := rand.Read(pad); err != nil {
			return nil, err
		}
		body, err := marshalEvent(e, p.writer, pad)
		if err != nil {
			return nil, err
		}
		out[i] = biz.Assessment{Code: 200, Records: [][]byte{body}}
	}
	return out, nil
}

func marshalEvent(e *biz.Envelope, writer string, pad []byte) ([]byte, error) {
	ev := &eventv1.DeviceEvent{
		Mid: e.MID.String(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT, TenantId: e.TenantID.String(),
		ProductId: e.ProductID.String(), DeviceId: e.DeviceID.String(), EventTime: timestamppb.New(e.ReceiveTime),
		ReceiveTime: timestamppb.New(e.ReceiveTime),
		Payload:     &eventv1.DeviceEvent_Raw{Raw: &eventv1.RawMessage{Topic: writer, Payload: pad}},
	}
	return proto.Marshal(ev)
}

func (p *pipelineDouble) Settle(ctx context.Context, items []biz.Settlement) []biz.Result {
	p.mu.Lock()
	hold, stuck := p.hold, p.stuck
	p.holding = hold != nil
	p.mu.Unlock()
	if stuck {
		<-ctx.Done()
	}
	if hold != nil {
		<-hold
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.holding = false
	for i := range items {
		// 真实流水线在 ctx 取消后不再推送和应答，也不返回错误。
		if s := &items[i]; s.Conclusion != biz.Isolated && ctx.Err() == nil {
			p.settled = append(p.settled, string(s.Envelope.Payload))
		}
	}
	return make([]biz.Result, len(items))
}

func (p *pipelineDouble) names() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.settled...)
}

func (p *pipelineDouble) set(fn func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fn()
}

type writer struct {
	*Telemetry
	pipe *pipelineDouble
	stop func()
}

func (b *bench) writer(t *testing.T, name string, clk clock.Clock, prepare func(*pipelineDouble)) *writer {
	t.Helper()
	p := &pipelineDouble{writer: name}
	if prepare != nil {
		prepare(p)
	}
	c, err := NewConsumers(1, b.epoch.String(), nil, messageCount{}, nil)
	require.NoError(t, err)
	ready := make(chan struct{})
	close(ready)
	log, err := telemetry.NewLog(b.conn, "processor", name, b.epoch, 1)
	require.NoError(t, err)
	return &writer{pipe: p, Telemetry: c.Telemetry(TelemetryDeps{
		Log: log, State: telemetry.NewState(b.conn, b.epoch), Divert: telemetry.NewDiverter(b.conn, log, "processor"),
		Pipeline: p, Metrics: telemetry.NewMetrics(nil), Clock: clk, Logger: slog.New(slog.DiscardHandler),
		Replica: name, Ready: ready,
	})}
}

func (w *writer) run(t *testing.T) *writer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = w.Run(ctx)
	}()
	w.stop = func() { cancel(); <-done }
	t.Cleanup(w.stop)
	return w
}

// lane 返回不经过归属分配的处理循环，用于构造两个写者同时工作的场景。
func (w *writer) lane() *lane {
	return &lane{t: w.Telemetry, p: 0, done: make(chan struct{}), cancel: func() {}, logger: w.Logger}
}

func eventually(t *testing.T, what string, fn func() bool) {
	t.Helper()
	require.Eventually(t, fn, patience, 10*time.Millisecond, what)
}

func TestTelemetryCommitsInOrder(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a", "b")
	b.raw(t, "c")
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) {
		p.isolate = map[string]string{"b": "product_corrupted"}
	}).run(t)
	eventually(t, "写入来源位置", func() bool { return b.mark() == 2 })
	b.raw(t, "d")
	eventually(t, "继续处理", func() bool { return b.mark() == 3 })
	w.stop()
	require.Equal(t, []string{"a", "product_corrupted", "c", "d"}, sortedByPosition(b.outcomes(t)))
	require.Equal(t, []string{"a", "c", "d"}, w.pipe.names())
}

// sortedByPosition 把同一帧中先列事件、后列结论的顺序还原为来源次序。只有一条隔离，位置固定。
func sortedByPosition(got []string) []string {
	for i, v := range got {
		if v == "product_corrupted" && i > 1 {
			got = append([]string{got[0], v}, append(append([]string{}, got[1:i]...), got[i+1:]...)...)
		}
	}
	return got
}

// 两个副本同时处理同一分区，每条来源只能有一个结果（模型 Commit 的 Fixed）。
func TestTelemetryTwoWriters(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	one, two := b.writer(t, "one", clock.Real(), nil), b.writer(t, "two", clock.Real(), nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var g sync.WaitGroup
	for _, w := range []*writer{one, two} {
		l := w.lane()
		g.Go(func() { l.run(ctx) })
	}
	var want []string
	for i := range 60 {
		names := []string{fmt.Sprint(i, "x"), fmt.Sprint(i, "y")}
		want = append(want, names...)
		b.raw(t, names...)
	}
	eventually(t, "全部写入", func() bool { return b.mark() == 60 })
	cancel()
	g.Wait()
	require.Equal(t, want, b.outcomes(t))
	done := map[string]bool{}
	for _, name := range append(one.pipe.names(), two.pipe.names()...) {
		done[name] = true
	}
	require.Len(t, done, len(want), "每条上报都执行过提交后动作")
}

// 写入已生效但确认丢失。重读末帧后从它的来源终点继续，不能只更新序号再写一次（模型的 resync）。
func TestTelemetryUncertainWrite(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a", "b")
	b.raw(t, "c")
	w := b.writer(t, "one", clock.Real(), nil)
	l := w.lane()
	require.NoError(t, l.resume(t.Context()))
	reader, err := l.open(t.Context(), telemetry.Source{}, 0)
	require.NoError(t, err)
	defer reader.close()
	entries, err := reader.through(t.Context(), telemetry.Source{Sequence: 1, Index: 1, Last: true})
	require.NoError(t, err)
	results, err := l.assess(t.Context(), entries)
	require.NoError(t, err)
	stale := l.tail
	require.NoError(t, l.write(t.Context(), assemble(entries, results)))
	l.tail = stale // 本地没有收到确认

	require.ErrorIs(t, l.write(t.Context(), assemble(entries, results)), telemetry.ErrConflict)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); l.run(ctx) }()
	eventually(t, "继续处理", func() bool { return b.mark() == 2 })
	cancel()
	<-done
	require.Equal(t, []string{"a", "b", "c"}, b.outcomes(t))
	require.Equal(t, []string{"a", "b", "c"}, w.pipe.names(), "已写入但没有完成动作的帧要补做")
}

// 动作完成之前退出时，接管者补做末帧的动作（模型的 redo）。动作已完成时不再重复（模型的 skip）。
func TestTelemetryTakeover(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a")
	first := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) { p.hold = make(chan struct{}) })
	crashed := first.lane()
	go crashed.run(t.Context())
	eventually(t, "已写入，动作未完成", func() bool {
		first.pipe.mu.Lock()
		defer first.pipe.mu.Unlock()
		return first.pipe.holding
	})
	b.raw(t, "b")
	require.Never(t, func() bool { return b.mark() > 0 || b.logged() > 1 }, 1500*time.Millisecond,
		50*time.Millisecond, "动作完成前不推进来源位置，也不提交下一帧（模型的 mark 与 serial）")

	second := b.writer(t, "two", clock.Real(), nil).run(t)
	eventually(t, "补做并继续", func() bool { return b.mark() == 2 })
	require.Equal(t, []string{"a", "b"}, second.pipe.names())
	second.stop()

	third := b.writer(t, "three", clock.Real(), nil).run(t)
	b.raw(t, "c")
	eventually(t, "继续处理", func() bool { return b.mark() == 3 })
	require.Equal(t, []string{"c"}, third.pipe.names(), "正常退出后不重复执行动作")
	// 旧副本恢复后不能覆盖更靠后的来源位置，也不会写入第二份结果。
	close(first.pipe.hold)
	first.pipe.set(func() { first.pipe.hold = nil })
	require.Never(t, func() bool { return b.mark() != 3 }, 1500*time.Millisecond, 50*time.Millisecond)
	require.Equal(t, []string{"a", "b", "c"}, b.outcomes(t))
}

// 停止信号在计算与写入之间到达时，已写入的一帧仍要执行完动作。否则位置已经推进，接管者不会补做（模型的 settle）。
func TestTelemetryStopFinishesActions(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a", "bad")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) {
		p.computed = cancel
		p.isolate = map[string]string{"bad": biz.ReasonPanic}
	})
	first.lane().run(ctx)
	require.EqualValues(t, 1, b.logged())
	require.Equal(t, []string{"a"}, first.pipe.names())

	second := b.writer(t, "two", clock.Real(), nil).run(t)
	b.raw(t, "c")
	eventually(t, "继续处理", func() bool { return b.mark() == 2 })
	second.stop()
	require.Contains(t, append(first.pipe.names(), second.pipe.names()...), "a")
	dlq, err := b.conn.JetStream().Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	info, err := dlq.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, info.State.Msgs, "隔离的上报由接管者写入死信")
}

// 动作超时后其余部分被跳过，位置不能推进。恢复后由本副本补做，不必等待接管。
func TestTelemetryRetriesTimedOutActions(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a")
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) { p.stuck = true })
	w.budget = 50 * time.Millisecond
	w.run(t)
	eventually(t, "已写入", func() bool { return b.logged() == 1 })
	require.Never(t, func() bool { return b.mark() > 0 }, 1500*time.Millisecond, 50*time.Millisecond)
	w.pipe.set(func() { p := w.pipe; p.stuck = false })
	eventually(t, "补做后推进", func() bool { return b.mark() == 1 })
	require.Equal(t, []string{"a"}, w.pipe.names())
	require.EqualValues(t, 1, b.logged(), "不重复写入")
}

// panic 属于程序缺陷，隔离时记录来源位置，不含报文内容。
func TestTelemetryLogsPanic(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a", "bad", "broken")
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) {
		p.isolate = map[string]string{"bad": biz.ReasonPanic, "broken": "product_corrupted"}
	})
	var out bytes.Buffer
	w.Logger = slog.New(slog.NewTextHandler(&out, nil))
	w.run(t)
	eventually(t, "隔离后继续", func() bool { return b.mark() == 1 })
	w.stop()
	require.Equal(t, 1, strings.Count(out.String(), "level=ERROR"), out.String())
	require.Contains(t, out.String(), "partition=0")
	require.Regexp(t, `source=\S+`, out.String())
}

// 接管者补做时原始帧已被裁剪，说明前一个持有者已经完成。重新读取来源位置后继续，不能报丢失。
func TestTelemetryTakeoverAfterTrim(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a")
	b.raw(t, "b")
	first := b.writer(t, "one", clock.Real(), nil).run(t)
	eventually(t, "处理完", func() bool { return b.mark() == 2 })
	first.stop()
	raw, err := b.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetryRaw, 0))
	require.NoError(t, err)
	require.NoError(t, raw.Purge(t.Context()))
	l := b.writer(t, "two", clock.Real(), nil).lane()
	require.ErrorIs(t, l.gap(t.Context(), &telemetry.GapError{Want: 1, Got: 3}), errSuperseded)
	require.ErrorIs(t, l.gap(t.Context(), &telemetry.GapError{Want: 3, Got: 4}), errRawLost)

	second := b.writer(t, "two", clock.Real(), nil).run(t)
	b.raw(t, "c")
	eventually(t, "继续处理", func() bool { return b.mark() == 3 })
	require.Equal(t, []string{"c"}, second.pipe.names())
}

// 原始日志真的丢失时停在原地，不能越过缺口（须由人工核对并更换来源代）。
func TestTelemetryStopsOnRawLoss(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	for _, name := range []string{"a", "b", "c"} {
		b.raw(t, name)
	}
	raw, err := b.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetryRaw, 0))
	require.NoError(t, err)
	require.NoError(t, raw.DeleteMsg(t.Context(), 2))
	w := b.writer(t, "one", clock.Real(), nil).run(t)
	eventually(t, "处理缺口之前的部分", func() bool { return b.mark() == 1 })
	require.Never(t, func() bool { return b.mark() > 1 }, 1500*time.Millisecond, 50*time.Millisecond)
	require.Equal(t, []string{"a"}, w.pipe.names())
}

func TestTelemetryWaitsForDependency(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a")
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) { p.down = biz.ErrProductUnavailable }).run(t)
	eventually(t, "反复重试", func() bool {
		w.pipe.mu.Lock()
		defer w.pipe.mu.Unlock()
		return w.pipe.assessed >= 3
	})
	require.Empty(t, b.frames(t), "依赖故障时不写结论，也不跳过")
	w.pipe.set(func() { w.pipe.down = nil })
	eventually(t, "恢复", func() bool { return b.mark() == 1 })
	require.Equal(t, []string{"a"}, b.outcomes(t))
}

// 结果过大时拆成多帧，重启后从原始帧的中间继续。单条仍装不下时隔离，不能堵住分区。
func TestTelemetrySplitsLargeResults(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a", "b", "huge", "c")
	b.raw(t, "d")
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) {
		p.padding = map[string]int{"a": 600 << 10, "b": 600 << 10, "c": 600 << 10, "huge": 950 << 10}
	}).run(t)
	eventually(t, "处理完", func() bool { return b.mark() == 2 })
	w.stop()
	require.ElementsMatch(t, []string{"a", "b", "result_invalid", "c", "d"}, b.outcomes(t))
	frames := b.frames(t)
	require.GreaterOrEqual(t, len(frames), 3)
	require.False(t, frames[0].GetThrough().GetLast(), "来源终点停在原始帧中间")

	// 只留下第一帧，相当于在两帧之间退出。
	other := newBench(t, 64<<20)
	other.names = b.names
	copyRaw(t, b, other)
	tail, err := other.log.Append(t.Context(), 0, telemetry.Tail{}, frames[0])
	require.NoError(t, err)
	require.EqualValues(t, 1, tail.Sequence)
	next := other.writer(t, "two", clock.Real(), nil).run(t)
	eventually(t, "从中间继续", func() bool { return other.mark() == 2 })
	require.Equal(t, []string{"a", "b", "huge", "c", "d"}, other.outcomes(t))
	require.Equal(t, []string{"a", "b", "huge", "c", "d"}, next.pipe.names())
}

func copyRaw(t *testing.T, from, to *bench) {
	t.Helper()
	s, err := from.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTelemetryRaw, 0))
	require.NoError(t, err)
	for seq := uint64(1); seq <= uint64(from.last); seq++ {
		m, err := s.GetMsg(t.Context(), seq)
		require.NoError(t, err)
		_, err = to.conn.JetStream().PublishMsg(t.Context(), &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
		require.NoError(t, err)
	}
}

// 隔离的信封写入死信后，能通过现有链路对重放消息的全部校验。损坏的整帧只保留原文。
func TestTelemetryIsolation(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	good := b.entry(t, "bad-product")
	b.publish(t, []*eventv1.UplinkFrameEntry{good, {Envelope: []byte("broken")}})
	_, err := b.conn.JetStream().PublishMsg(t.Context(), &nats.Msg{
		Subject: mq.TelemetryRawSubject(0), Header: nats.Header{mq.HeaderType: {mq.CETypeUplinkFramed}}, Data: []byte("x"),
	})
	require.NoError(t, err)
	b.last++
	b.raw(t, "after")
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) {
		p.isolate = map[string]string{"bad-product": "product_corrupted"}
	}).run(t)
	eventually(t, "越过损坏的内容", func() bool { return b.mark() == 3 })
	w.stop()
	require.ElementsMatch(t, []string{"product_corrupted", "envelope_invalid", frameCorrupted, "after"}, b.outcomes(t))

	// 隔离结论带上设备，规则服务据此只影响这台设备。信封无法核实时留空。
	var sent eventv1.UplinkEnvelope
	require.NoError(t, proto.Unmarshal(good.GetEnvelope(), &sent))
	owners := map[string]string{}
	for _, f := range b.frames(t) {
		for _, o := range f.GetOutcomes() {
			owners[o.GetReason()] = o.GetTenantId() + "/" + o.GetDeviceId()
		}
	}
	require.Equal(t, map[string]string{
		"product_corrupted": sent.GetTenantId() + "/" + sent.GetDeviceId(), "envelope_invalid": "/", frameCorrupted: "/",
	}, owners)

	dlq, err := b.conn.JetStream().Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	info, err := dlq.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 3, info.State.Msgs)
	m, err := dlq.GetMsg(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, mq.DLQSubject("processor", TelemetryConsumer), m.Subject)
	require.Equal(t, "TELEMETRY_RAW_0", m.Header.Get(mq.HeaderDLQStream))
	require.Equal(t, "1", m.Header.Get(mq.HeaderDLQSequence))
	require.Equal(t, "0", m.Header.Get(mq.HeaderDLQIndex))
	require.Equal(t, "product_corrupted", m.Header.Get(mq.HeaderDLQReason))
	require.Equal(t, mq.UplinkSubject(0), m.Header.Get(mq.HeaderDLQSubject))
	require.Equal(t, good.Envelope, m.Data)
	d, err := newDecoder(1)
	require.NoError(t, err)
	d.sourceEpoch = b.epoch.String()
	replay := nats.Header{}
	for k, v := range m.Header {
		if !strings.HasPrefix(k, "Iot-Dlq-") {
			replay[k] = v
		}
	}
	mid := m.Header.Get(mq.HeaderID)
	replay[mq.HeaderMsgID] = []string{mid}
	msg := &mq.Message{Subject: mq.UplinkSubject(0), Header: replay, Data: m.Data}
	e, err := d.uplink(msg, "")
	require.NoError(t, err)
	require.True(t, trustedHeaders(msg, e), "还原的消息头与接入节点写入的一致")
}

// 日志写满时原地等待，积压留在原始日志。已完成的部分仍要写入来源位置，否则原始日志不能裁剪。
func TestTelemetryLogFull(t *testing.T) {
	t.Parallel()
	b := newBench(t, 1600<<10)
	b.raw(t, "a", "b", "c")
	big := 700 << 10 // 每条单独成帧，日志只装得下前两帧
	b.writer(t, "one", clock.Real(), func(p *pipelineDouble) {
		p.padding = map[string]int{"a": big, "b": big, "c": big}
	}).run(t)
	settled := func(want telemetry.Source) bool {
		m, err := b.state.SourcePosition(context.Background(), 0)
		return err == nil && m.Source == want
	}
	eventually(t, "写入前两帧", func() bool { return settled(telemetry.Source{Sequence: 1, Index: 1}) })
	require.Never(t, func() bool { return b.logged() > 2 }, 1500*time.Millisecond, 50*time.Millisecond)
	_, err := b.conn.JetStream().UpdateStream(t.Context(), mq.TelemetryStream(0, mq.StreamOptions{MaxBytes: 8 << 20}))
	require.NoError(t, err)
	eventually(t, "扩容后继续", func() bool { return settled(telemetry.Source{Sequence: 1, Index: 2, Last: true}) })
	require.EqualValues(t, 3, b.logged(), "同一帧没有重复写入")
}

// 空闲分区写入一帧空帧，旧的末帧才能裁剪。空帧之后不再重复写。
func TestTelemetryIdleFrame(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a")
	clk := clock.NewFake(time.Now())
	l := b.writer(t, "one", clk, nil).lane()
	ctx := t.Context()
	require.NoError(t, l.resume(ctx))
	reader, err := l.open(ctx, telemetry.Source{}, 0)
	require.NoError(t, err)
	defer reader.close()
	entries, err := reader.through(ctx, telemetry.Source{Sequence: 1, Last: true})
	require.NoError(t, err)
	require.NoError(t, l.commit(ctx, entries))
	require.NoError(t, l.idle(ctx))
	require.Len(t, b.frames(t), 1)
	clk.Advance(idleInterval)
	require.NoError(t, l.idle(ctx))
	clk.Advance(idleInterval)
	require.NoError(t, l.idle(ctx))
	frames := b.frames(t)
	require.Len(t, frames, 2)
	require.Empty(t, frames[1].GetRecords())
	require.Equal(t, frames[0].GetThrough().GetSequence(), frames[1].GetThrough().GetSequence())
	b.raw(t, "b")
	entries, err = reader.through(ctx, telemetry.Source{Sequence: 2, Last: true})
	require.NoError(t, err)
	require.NoError(t, l.commit(ctx, entries))
	require.Equal(t, []string{"a", "b"}, b.outcomes(t))
}

// 末帧是空帧而来源位置仍落后时，没有动作可以补做，但位置必须追上，否则窗口会一直等到下一条上报
// （模型 Commit 在来源位置滞后写入时找到的反例）。
func TestTelemetryResumesFromIdleFrame(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	b.raw(t, "a")
	w := b.writer(t, "one", clock.Real(), nil)
	l := w.lane()
	ctx := t.Context()
	require.NoError(t, l.resume(ctx))
	reader, err := l.open(ctx, telemetry.Source{}, 0)
	require.NoError(t, err)
	defer reader.close()
	entries, err := reader.through(ctx, telemetry.Source{Sequence: 1, Last: true})
	require.NoError(t, err)
	l.saved = l.t.Clock.Now() // 还没有到写入来源位置的时间
	require.NoError(t, l.commit(ctx, entries))
	require.NoError(t, l.write(ctx, &frame{Through: l.tail.Frame.GetThrough()}))
	require.Zero(t, b.mark())

	next := b.writer(t, "two", clock.Real(), nil).run(t)
	require.Eventually(t, func() bool { return b.mark() == 1 }, 4*time.Second, 10*time.Millisecond)
	require.Empty(t, next.pipe.names(), "空帧之前的动作已经完成，不重复执行")
}

func TestTelemetryRejectsRebuiltRaw(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	_, err := b.log.Append(t.Context(), 0, telemetry.Tail{}, &eventv1.TelemetryFrame{
		Through: &eventv1.TelemetrySource{Sequence: 5, Last: true},
	})
	require.NoError(t, err)
	b.raw(t, "a")
	l := b.writer(t, "one", clock.Real(), nil).lane()
	err = l.process(t.Context())
	require.True(t, errors.Is(err, errRawLost), "%v", err)
}

// 扩缩和落后告警依赖处理器的落后量：有积压时计入没有处理完的帧，追平后归零，让出分区后不再报告。
func TestTelemetryReportsLag(t *testing.T) {
	t.Parallel()
	b := newBench(t, 64<<20)
	names := make([]string, telemetry.MaxEntries)
	for i := range names {
		names[i] = fmt.Sprint(i)
	}
	const total = 6 // 超过一批能处理的 4 帧
	for range total {
		b.raw(t, names...)
	}
	hold := make(chan struct{})
	w := b.writer(t, "one", clock.Real(), func(p *pipelineDouble) { p.hold = hold })
	reg := prometheus.NewRegistry()
	w.Metrics = telemetry.NewMetrics(reg)
	w.run(t)
	lag := func(name string) float64 { return gaugeOf(reg, name, telemetry.WriterName) }
	hold <- struct{}{} // 放行第一批，第二批停在提交后动作
	eventually(t, "报告积压", func() bool { return lag("iot_telemetry_reader_lag_frames") > 0 })
	// 第一批含几帧取决于到达的快慢，按它写入的来源位置核对。
	require.InDelta(t, total-b.frames(t)[0].GetThrough().GetSequence(), lag("iot_telemetry_reader_lag_frames"), 0)
	require.Positive(t, lag("iot_telemetry_reader_lag_seconds"))
	close(hold)
	eventually(t, "追平后归零", func() bool {
		return lag("iot_telemetry_reader_lag_frames") == 0 && lag("iot_telemetry_reader_lag_seconds") == 0
	})
	w.stop()
	require.InDelta(t, -1, lag("iot_telemetry_reader_lag_frames"), 0)
	require.InDelta(t, -1, lag("iot_telemetry_reader_lag_seconds"), 0)
}

// gaugeOf 返回指定读者的指标值，没有这个序列时返回 −1。
func gaugeOf(reg *prometheus.Registry, name, reader string) float64 {
	families, err := reg.Gather()
	if err != nil {
		return -1
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "reader" && l.GetValue() == reader {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return -1
}
