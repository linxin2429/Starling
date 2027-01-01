package pipeline

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func observedWriter(t *testing.T) (bus, *writerMonitor, jetstream.Consumer) {
	t.Helper()
	conn, err := nats.Connect(mqtest.RunServer(t), nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	b := bus{conn, js}
	ctx := t.Context()
	stream, err := js.CreateStream(ctx, mq.EventsStream(0, mq.StreamOptions{MaxBytes: 1 << 20, Replicas: 1}))
	require.NoError(t, err)
	c, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: tdWriter, AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: mq.ServerMaxDeliver})
	require.NoError(t, err)
	w, err := b.watchWriters(clock.Real())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unsubscribe(w.subs)) })
	return b, w, c
}

func nextWriterMsg(t *testing.T, c jetstream.Consumer) jetstream.Msg {
	t.Helper()
	m, err := c.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	return m
}

// 真正的正常 ACK 和 InProgress 不应触发任何观测订阅。
func TestWriterObservationNormal(t *testing.T) {
	b, w, c := observedWriter(t)
	ctx := t.Context()
	for range 4 {
		_, err := b.js.Publish(ctx, "iot.evt.0.prop.sample", []byte{1})
		require.NoError(t, err)
		m := nextWriterMsg(t, c)
		require.NoError(t, m.InProgress())
		require.NoError(t, m.DoubleAck(ctx))
	}
	events, err := w.collect(ctx, b.conn)
	nak, ack := events.NAK, events.ACK
	require.NoError(t, err)
	require.Empty(t, nak)
	require.Empty(t, ack)
	for _, sub := range w.subs {
		n, err := sub.Delivered()
		require.NoError(t, err)
		require.Zero(t, n, sub.Subject)
	}
}

// 真实服务端生成的 NAK 通告与第二次交付的正向 ACK 必须能按原始流序号配对。
func TestWriterObservationRetry(t *testing.T) {
	b, w, c := observedWriter(t)
	ctx := t.Context()
	_, err := b.js.Publish(ctx, "iot.evt.0.prop.sample", []byte{1})
	require.NoError(t, err)
	require.NoError(t, nextWriterMsg(t, c).NakWithDelay(time.Millisecond))
	m := nextWriterMsg(t, c)
	require.NoError(t, m.InProgress())
	require.NoError(t, m.Ack())
	events, err := w.collect(ctx, b.conn)
	nak, ack := events.NAK, events.ACK
	require.NoError(t, err)
	require.Len(t, nak, 1)
	require.Len(t, ack, 1)
	require.Equal(t, tdWriter, nak[0].Consumer)
	require.EqualValues(t, 1, nak[0].Delivered)
	require.EqualValues(t, 2, ack[0].Delivered)
	require.Equal(t, nak[0].Sequence, ack[0].Sequence)
}

func TestWriterObservationTerminal(t *testing.T) {
	for _, name := range []string{"repeat", "term"} {
		t.Run(name, func(t *testing.T) {
			b, w, c := observedWriter(t)
			_, err := b.js.Publish(t.Context(), "iot.evt.0.prop.sample", []byte{1})
			require.NoError(t, err)
			first := nextWriterMsg(t, c)
			if name == "repeat" {
				require.NoError(t, first.Nak())
				require.NoError(t, nextWriterMsg(t, c).Nak())
			} else {
				require.NoError(t, first.TermWithReason("writer test"))
			}
			require.Eventually(t, func() bool {
				_, err := w.collect(t.Context(), b.conn)
				return errors.Is(err, errFailed)
			}, 3*time.Second, 10*time.Millisecond)
		})
	}
}

func writerBus(t *testing.T) (bus, jetstream.Consumer) {
	t.Helper()
	ctx := t.Context()
	conn, err := nats.Connect(mqtest.RunServer(t), nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	opts := mq.StreamOptions{MaxBytes: 1 << 20, Replicas: 1}
	for i := range partitions {
		configs := []jetstream.StreamConfig{mq.TraceStream(i, opts), mq.EventsStream(i, opts), mq.UplinkStream(i, opts)}
		for n := range configs {
			_, err := js.CreateStream(ctx, configs[n])
			require.NoError(t, err)
		}
		_, err := js.CreateConsumer(ctx, mq.UplinkStream(i, opts).Name, jetstream.ConsumerConfig{Durable: "processor-uplink", AckPolicy: jetstream.AckExplicitPolicy})
		require.NoError(t, err)
	}
	_, err = js.CreateStream(ctx, mq.ScriptRetryStream(opts))
	require.NoError(t, err)
	_, err = js.CreateStream(ctx, mq.DomainStream(opts))
	require.NoError(t, err)
	var writer jetstream.Consumer
	for name, streams := range writerSubjects() {
		for _, s := range streams {
			cfg := jetstream.ConsumerConfig{Durable: name, MaxDeliver: mq.ServerMaxDeliver, AckPolicy: jetstream.AckExplicitPolicy}
			switch name {
			case tdWriter:
				cfg.FilterSubject = mq.EventTypeFilter(mq.EventTypeProp)
			case cmdWriter:
				cfg.FilterSubject = mq.EventTypeFilter(mq.EventTypeCmd)
			}
			c, err := js.CreateConsumer(ctx, s, cfg)
			require.NoError(t, err)
			if name == tdWriter && s == "EVENTS_0" {
				writer = c
			}
		}
	}
	return bus{conn, js}, writer
}

func writerPull(t *testing.T, c jetstream.Consumer, b bus) jetstream.Msg {
	t.Helper()
	_, err := b.js.Publish(t.Context(), "iot.evt.0.prop.tenant.device", []byte{1})
	require.NoError(t, err)
	return nextWriterMsg(t, c)
}

// 25 项真实 durable。首批成功 ACK、第二批 NAK、第三批本地续期，恢复后只补投第二批。
// 在暂停期提前取出补投并 ACK 的反例中，末次快照的 NumAckPending 看不出增长，但消费者序号一定增长。
func TestWriterPausedDelivery(t *testing.T) {
	b, c := writerBus(t)
	for _, early := range []bool{false, true} {
		t.Run(fmt.Sprintf("early=%t", early), func(t *testing.T) {
			ctx := t.Context()
			freeze := clock.Real().Now().Add(-time.Millisecond).UTC().Truncate(time.Millisecond)
			clk := clock.NewFake(freeze)
			w, err := b.watchWriters(clk)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, unsubscribe(w.subs)) })
			j := job{bus: b, clk: clk}
			snapshot := func() writerSnapshot {
				t.Helper()
				got, err := j.writerSnapshot(ctx)
				require.NoError(t, err)
				require.Len(t, got, 25)
				return got
			}
			p := writerEvidence{Initial: snapshot(), Oldest: map[string]uint64{}}
			require.NoError(t, writerPull(t, c, b).DoubleAck(ctx))
			reject := writerPull(t, c, b)
			held := writerPull(t, c, b)
			require.NoError(t, held.InProgress())
			require.NoError(t, reject.NakWithDelay(time.Millisecond))
			require.Eventually(t, func() bool {
				events, err := w.collect(ctx, b.conn)
				nak := events.NAK
				return err == nil && len(nak) == 1
			}, 3*time.Second, 10*time.Millisecond)
			clk.Advance(10 * time.Second)
			p.Opened = []time.Time{clk.Now().Add(-time.Second), clk.Now()}
			require.NoError(t, p.capturePause([]writerSnapshot{snapshot()}))
			for _, s := range mq.TraceStreamNames(partitions) {
				stream, err := b.js.Stream(ctx, s)
				require.NoError(t, err)
				p.Oldest[s] = stream.CachedInfo().State.FirstSeq
			}
			redeliver := func() {
				t.Helper()
				m := nextWriterMsg(t, c)
				meta, err := m.Metadata()
				require.NoError(t, err)
				require.EqualValues(t, 2, meta.NumDelivered)
				require.NoError(t, m.DoubleAck(ctx))
			}
			if early {
				redeliver()
			}
			resume := freeze.Add(30 * time.Minute)
			clk.Advance(resume.Sub(clk.Now()))
			p.Frozen = snapshot()
			require.NoError(t, held.DoubleAck(ctx))
			if !early {
				redeliver()
			}
			clk.Advance(15 * time.Minute)
			p.Final = snapshot()
			p.writerEvents, err = w.collect(ctx, b.conn)
			require.NoError(t, err)
			require.Len(t, p.ACK, 1)
			counts, err := p.check(period{"outage", freeze.UnixMilli(), clk.Now().UnixMilli(), true}, resume)
			if early {
				require.ErrorContains(t, err, "暂停期间仍有拉取或发生投递")
				return
			}
			require.NoError(t, err)
			require.Equal(t, retryCount{NAK: 1, ACK: 1}, counts[tdWriter])
		})
	}
}

// 使用进程内 JetStream 和受控时钟执行完整采集流程，不启动 Docker，不模拟 NATS 订阅与快照。
func TestWriterEvidenceCapture(t *testing.T) {
	b, _ := writerBus(t)
	e, engine := timedFault(t, outage)
	e.bus = b
	opened := e.clk.Now().Add(11 * time.Second)
	e.containers.run = func(ctx context.Context, args ...string) ([]byte, error) {
		if args[0] == "ps" && strings.HasSuffix(args[len(args)-1], "=data-writer") {
			return []byte(strings.Repeat("a", 64) + "\n" + strings.Repeat("b", 64)), nil
		}
		if args[0] == "logs" {
			return []byte(fmt.Sprintf(`{"time":%q,"msg":"写入依赖熔断状态变化","state":2,"dependency":"tdengine"}`, opened.Format(time.RFC3339Nano))), nil
		}
		return engine.engine(ctx, args...)
	}
	require.NoError(t, e.inject(t.Context()))
	var proof writerEvidence
	require.NoError(t, readJSON(filepath.Join(e.l.runDir, "writer-outage.json"), &proof))
	require.Equal(t, e.l.runID, proof.ID)
	require.Len(t, proof.Opening, 25)
	require.Len(t, proof.Paused, 25)
	counts, err := proof.check(period{"outage", e.r.Events["adapter_freeze"], e.clk.Now().UnixMilli(), true}, time.UnixMilli(e.r.Events["adapter_resume"]))
	require.NoError(t, err)
	require.Equal(t, retryCount{}, counts[tdWriter])
	require.NoError(t, b.js.DeleteConsumer(t.Context(), mq.StreamDomain, tslWriter))
	_, err = e.writerSnapshot(t.Context())
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
}

// 同一服务端终止通告可由资源淘汰或消费者 Term 触发。只有前者、且已越过流首序号才允许。
func TestWriterTraceEviction(t *testing.T) {
	b, w, _ := observedWriter(t)
	ctx := t.Context()
	cfg := mq.TraceStream(0, mq.StreamOptions{MaxBytes: 2048, Replicas: 1})
	s, err := b.js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	c, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: traceWriter, MaxDeliver: mq.ServerMaxDeliver, AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	publish := func(size int) {
		t.Helper()
		_, err := b.js.Publish(ctx, mq.TraceSubject(0), make([]byte, size))
		require.NoError(t, err)
	}
	publish(1100)
	require.NoError(t, nextWriterMsg(t, c).NakWithDelay(time.Minute))
	// 延迟 NAK 会让服务端在 10 ms 后检查待确认消息。检查与淘汰同时发生时，服务端直接删除待确认记录，不发终止通告。
	// 重投由同一次检查触发，收到第二条的重投后再淘汰第一条。
	publish(1)
	require.NoError(t, nextWriterMsg(t, c).NakWithDelay(time.Millisecond))
	require.NoError(t, nextWriterMsg(t, c).DoubleAck(ctx))
	require.Eventually(t, func() bool {
		events, err := w.collect(ctx, b.conn)
		return err == nil && len(events.NAK) == 2
	}, 2*time.Second, 10*time.Millisecond)
	publish(1100)
	checkTraceEviction(t, w, b, 1)
	info, err := s.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, info.State.FirstSeq)
	require.NoError(t, nextWriterMsg(t, c).TermWithReason("permanent"))
	require.Eventually(t, func() bool {
		_, err := w.collect(ctx, b.conn)
		return errors.Is(err, errFailed)
	}, 2*time.Second, 10*time.Millisecond)
}

func checkTraceEviction(t *testing.T, w *writerMonitor, b bus, sequence uint64) {
	t.Helper()
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		events, err := w.collect(t.Context(), b.conn)
		require.NoError(tt, err)
		require.NotEmpty(tt, events.Evictions)
		for _, ev := range events.Evictions {
			require.Equal(tt, sequence, ev.Sequence)
			require.EqualValues(tt, 1, ev.Attempts)
			require.Equal(tt, traceWriter, ev.Consumer)
		}
	}, 3*time.Second, 10*time.Millisecond)
}

// 即便服务端真实没有发生重投，少了一个订阅也不能签收零重投。
func TestWriterObservationMissing(t *testing.T) {
	b, w, _ := observedWriter(t)
	require.NoError(t, w.subs[0].Unsubscribe())
	_, err := w.collect(t.Context(), b.conn)
	require.ErrorIs(t, err, errInvalid)
	w.subs = w.subs[1:]
}

// 进入停机操作前，缺失实际目标或 NATS 观测连接断开时，不能向容器发出停止命令。
func TestWriterMissingBeforeInjection(t *testing.T) {
	e, m := timedFault(t, columnSets)
	require.Error(t, e.tdOutage(t.Context()), "多列场景缺少独立 outage 阶段")
	e.t.Phases[0].Name = "outage"
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, e.tdOutage(ctx), context.Canceled)
	conn, err := nats.Connect(mqtest.RunServer(t), nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	e.bus = bus{conn, js}
	require.Error(t, e.tdOutage(t.Context()), "消费者快照为空")
	conn.Close()
	require.Error(t, e.tdOutage(t.Context()), "订阅连接已关闭")
	require.Empty(t, m.commands)
}

// 只有容器存在无法证明开路，开路日志也不能替代遗漏的实时服务端快照。
func TestWriterOpeningNeedsSnapshots(t *testing.T) {
	e, _ := timedFault(t, outage)
	now := e.clk.Now()
	e.r.event("adapter_freeze", now.Add(-time.Minute))
	ids := []byte(strings.Repeat("1", 64) + "\n" + strings.Repeat("2", 64))
	var lines []byte
	e.containers.run = func(_ context.Context, args ...string) ([]byte, error) {
		if args[0] == "ps" {
			return ids, nil
		}
		return lines, nil
	}
	require.ErrorContains(t, e.observePause(t.Context(), now, &writerEvidence{}), "开路时间")
	lines = []byte(fmt.Sprintf(`{"time":%q,"msg":"写入依赖熔断状态变化","state":2,"dependency":"tdengine"}`, now.Add(-time.Second).Format(time.RFC3339Nano)))
	require.ErrorContains(t, e.observePause(t.Context(), now, &writerEvidence{}), "未采齐")
}
