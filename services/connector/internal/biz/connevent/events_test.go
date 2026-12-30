package connevent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type publication struct {
	event *biz.Envelope
	ack   chan error
}

type recorder struct {
	sent     chan publication
	traced   chan *biz.Trace
	traceAck chan error
}

func (r *recorder) Partition(id uuid.UUID) int { return int(id[0]) % 4 }
func (r *recorder) Publish(_ context.Context, e *biz.Envelope) <-chan error {
	done := make(chan error, 1)
	r.sent <- publication{event: e, ack: done}
	return done
}

func (r *recorder) Trace(_ context.Context, e *biz.Trace) <-chan error {
	r.traced <- e
	return r.traceAck
}

type fixture struct {
	*Events
	*recorder
	traces  *Traces
	clk     *clock.Fake
	session biz.Session
}

func setup(t *testing.T) *fixture {
	t.Helper()
	return setupWithRate(t, 0)
}

func setupWithRate(t *testing.T, drainRate int) *fixture {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.ConnEvents.DrainRate = drainRate
	cfg.Trace.Inflight = 8
	clk := clock.NewFake(time.Unix(100, 0))
	log := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	m := telemetry.New(prometheus.NewRegistry())
	pub := &recorder{make(chan publication, 20), make(chan *biz.Trace, 20), make(chan error, 20)}
	tasks := biz.NewTasks()
	t.Cleanup(tasks.Stop)
	parts := uplink.NewPartitions(4, cfg.ConnEvents, cfg.Uplink.StallAfter, clk, m)
	return &fixture{
		Events: New(cfg.ConnEvents, 4, cfg.Uplink.CommitTimeout, parts, pub, clk, tasks, log),
		traces: NewTraces(cfg.Trace, pub, clk, tasks, m), clk: clk, recorder: pub,
		session: biz.Session{Device: biz.Device{Key: biz.Key{ProductKey: "product", DeviceName: "device"}, DeviceID: idgen.New()}, Epoch: 1},
	}
}

func TestDrainRateSurvivesRenewal(t *testing.T) {
	f := setupWithRate(t, 1000)
	check := func(normal, disconnect int) {
		t.Helper()
		for gate, want := range map[*limiter]int{f.reserve: normal, f.connect: normal, f.disconnect: disconnect} {
			require.Equal(t, want, gate.bucket.Burst())
			require.EqualValues(t, want, gate.bucket.Limit())
		}
	}
	f.SetNodes(4)
	check(425, 425)
	f.BeginDrain()
	check(425, 1000)
	f.SetNodes(5)
	check(340, 1000)
	f.SetNodes(1)
	check(1700, 1700)
	f.SetNodes(2)
	check(850, 1000)
	f.Reaped()
	check(850, 850)
	f.BeginDrain()
	f.SetNodes(4)
	check(425, 425)

	f = setup(t)
	f.SetNodes(4)
	f.BeginDrain()
	check(425, 425)
}

func (f *fixture) advance(d time.Duration) {
	synctest.Wait()
	f.clk.Advance(d)
	synctest.Wait()
}

func TestReconnectOrderAndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx, cancel := context.WithCancel(t.Context())
		f.SetNodes(2)
		a := f.Open(f.session.Key)
		timeout := make(chan struct{}, 2)
		a.Connected(ctx, biz.NewEnvelope(f.session, biz.ConnectEvent, f.clk.Now()), func() { timeout <- struct{}{} })
		var released atomic.Int32
		a.Disconnected(ctx, biz.NewEnvelope(f.session, biz.DisconnectEvent, f.clk.Now()), func(context.Context) error {
			if released.Add(1) == 1 {
				return errors.New("登记表临时不可用")
			}
			return nil
		})
		f.session.Epoch++
		b := f.Open(f.session.Key)
		b.Connected(ctx, biz.NewEnvelope(f.session, biz.ConnectEvent, f.clk.Now()), func() { timeout <- struct{}{} })
		synctest.Wait()
		cancel() // 原调用取消不能撤回连接事件。
		require.ErrorIs(t, f.Wait(ctx), context.Canceled)
		require.Len(t, f.sent, 1)
		first := <-f.sent
		require.Equal(t, biz.ConnectEvent, first.event.Kind)
		first.ack <- errors.New("未收到确认")
		f.advance(100 * time.Millisecond)
		retry := <-f.sent
		require.Equal(t, first.event.ID, retry.event.ID)
		f.advance(5 * time.Second)
		require.NotEmpty(t, timeout)
		retry.ack <- nil
		second := <-f.sent
		require.Equal(t, biz.DisconnectEvent, second.event.Kind)
		require.Equal(t, int64(1), second.event.Session.Epoch)
		require.Zero(t, released.Load())
		second.ack <- nil
		third := <-f.sent
		require.Equal(t, biz.ConnectEvent, third.event.Kind)
		require.Equal(t, int64(2), third.event.Session.Epoch)
		third.ack <- nil
		synctest.Wait()
		require.Equal(t, int32(1), released.Load())
		f.advance(100 * time.Millisecond)
		require.Equal(t, int32(2), released.Load())
		require.Empty(t, f.sent)
		b.Disconnected(t.Context(), biz.NewEnvelope(f.session, biz.DisconnectEvent, f.clk.Now()),
			func(context.Context) error { return nil })
		(<-f.sent).ack <- nil
		require.NoError(t, f.Wait(t.Context()))
		require.Empty(t, f.tails)
	})
}

func TestLimiterPromotionAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.SetNodes(f.total)
		token, verdict := f.Admit(t.Context(), f.session.Device)
		require.Equal(t, biz.Accepted, verdict)
		token()
		canceled, cancel := context.WithCancel(t.Context())
		defer cancel()
		queue := func(ctx context.Context, part int, priority <-chan struct{}) chan bool {
			result := make(chan bool, 1)
			f.tasks.Go(func() { result <- f.reserve.take(ctx, part, priority) })
			synctest.Wait()
			return result
		}
		first := queue(t.Context(), 0, nil)
		abandoned := queue(canceled, 1, nil)
		priority := make(chan struct{})
		last := queue(t.Context(), 0, priority)
		close(priority)
		cancel()
		require.False(t, <-abandoned)
		require.False(t, f.reserve.take(canceled, 0, nil))
		f.advance(time.Second)
		require.True(t, <-last)
		require.Empty(t, first)
		f.advance(time.Second)
		require.True(t, <-first)
		f.advance(0)
		require.Zero(t, f.reserve.waiting)
		_, result := f.Admit(canceled, f.session.Device)
		require.Equal(t, biz.Overloaded, result)
		f.commits.Pending(f.Partition(f.session.DeviceID), 100000)
		_, result = f.Admit(t.Context(), f.session.Device)
		require.Equal(t, biz.UplinkUnavailable, result)
	})
}

func TestLimiterSkipsPartitionWithoutSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Unix(100, 0))
		tasks := biz.NewTasks()
		defer tasks.Stop()
		var stalled atomic.Bool
		stalled.Store(true)
		l := newLimiter(2, 1, func(p int) bool { return p != 0 || !stalled.Load() }, clk, tasks)
		queue := func(ctx context.Context, part int) chan bool {
			result := make(chan bool, 1)
			tasks.Go(func() { result <- l.take(ctx, part, nil) })
			synctest.Wait()
			return result
		}
		advance := func() {
			synctest.Wait()
			clk.Advance(time.Second)
			synctest.Wait()
		}
		ctx, cancel := context.WithCancel(t.Context())
		blocked, abandoned := queue(t.Context(), 0), queue(ctx, 0)
		// 排在前面的停顿分区没有用掉令牌，另一分区每秒仍能放行一个。
		healthy := []chan bool{queue(t.Context(), 1), queue(t.Context(), 1)}
		advance()
		require.True(t, <-healthy[0])
		require.Empty(t, healthy[1])
		advance()
		require.True(t, <-healthy[1])
		require.Empty(t, blocked)
		cancel()
		require.False(t, <-abandoned)
		stalled.Store(false)
		advance()
		require.True(t, <-blocked)
		advance()
		require.Zero(t, l.waiting)
		require.False(t, l.serving)
	})
}

// 大量设备同时断开后，积压的离线事件多于在途名额。此时重连的设备不能等积压发完。
func TestReconnectDuringOfflineBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.SetNodes(f.total)
		offline := func(s biz.Session) {
			f.Open(s.Key).Disconnected(t.Context(), biz.NewEnvelope(s, biz.DisconnectEvent, f.clk.Now()),
				func(context.Context) error { return nil })
			synctest.Wait()
		}
		sessions := make([]biz.Session, 600)
		for i := range sessions {
			sessions[i] = f.session
			sessions[i].DeviceName = fmt.Sprint(i)
			sessions[i].DeviceID = uuid.UUID{byte(i % 4), byte(i >> 8), byte(i)}
			offline(sessions[i])
		}
		(<-f.sent).ack <- nil
		again := sessions[len(sessions)-1]
		again.Epoch++
		timeout := make(chan struct{}, 1)
		f.Open(again.Key).Connected(t.Context(), biz.NewEnvelope(again, biz.ConnectEvent, f.clk.Now()),
			func() { timeout <- struct{}{} })
		f.advance(time.Second)
		require.Len(t, f.sent, 1)
		first := <-f.sent
		require.Equal(t, again.DeviceName, first.event.Session.DeviceName)
		require.Equal(t, biz.DisconnectEvent, first.event.Kind)
		first.ack <- nil
		synctest.Wait()
		require.Len(t, f.sent, 1)
		second := <-f.sent
		require.Equal(t, biz.ConnectEvent, second.event.Kind)
		second.ack <- nil
		f.advance(10 * time.Second)
		require.Empty(t, timeout)
	})
}

func TestStopWithUnconfirmedEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.SetNodes(f.total)
		p := f.Open(f.session.Key)
		p.Connected(t.Context(), biz.NewEnvelope(f.session, biz.ConnectEvent, f.clk.Now()), func() {})
		p.Disconnected(t.Context(), biz.NewEnvelope(f.session, biz.DisconnectEvent, f.clk.Now()), func(context.Context) error { return nil })
		synctest.Wait()
		require.Len(t, f.sent, 1)
		f.tasks.Stop()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, f.Wait(ctx), context.Canceled)
	})
}

func TestTraceWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		tr, ctx := f.traces, t.Context()
		tr.Rejected(ctx, biz.Session{}, biz.AuthFailed, 4)
		tr.Rejected(ctx, f.session, biz.AuthFailed, 4)
		tr.Rejected(ctx, f.session, biz.AuthFailed, 0x86)
		synctest.Wait()
		require.Len(t, f.traced, 1)
		rejection := <-f.traced
		require.Equal(t, biz.ConnectRejected, rejection.Kind)
		require.Equal(t, byte(4), rejection.Code)
		f.traceAck <- nil

		event := biz.NewEnvelope(f.session, biz.ConnectEvent, f.clk.Now())
		tr.Connection(ctx, event, "will_retain_ignored", 0)
		connected := <-f.traced
		require.Equal(t, event.ID, connected.ID)
		f.traceAck <- nil
		first := string(make([]byte, 255)) + "中"
		tr.Reject(ctx, f.session, biz.PublishRejected, biz.ACLDenied, first)
		tr.Reject(ctx, f.session, biz.PublishRejected, biz.ACLDenied, "second")
		f.advance(time.Minute)
		tr.Tick(ctx)
		batch := <-f.traced
		require.EqualValues(t, 2, batch.Count)
		require.True(t, utf8.ValidString(batch.Detail))
		require.Equal(t, first[:255], batch.Detail)
		require.Empty(t, tr.attempts)
		f.traceAck <- nil
		tr.Reject(ctx, f.session, biz.SubscribeRejected, biz.SharedSubscription, "$share/g/#")
		f.advance(time.Minute)
		tr.Reject(ctx, f.session, biz.SubscribeRejected, biz.SharedSubscription, "next")
		require.Equal(t, "$share/g/#", (<-f.traced).Detail)
		f.traceAck <- nil
		offline := biz.NewEnvelope(f.session, biz.DisconnectEvent, f.clk.Now())
		offline.Reason = biz.NodeDrain
		tr.Connection(ctx, offline, "", 0x8b)
		last := make(map[biz.TraceKind]*biz.Trace)
		for range 2 {
			r := <-f.traced
			last[r.Kind] = r
			f.traceAck <- nil
		}
		require.Equal(t, "next", last[biz.SubscribeRejected].Detail)
		require.Equal(t, offline.ID, last[biz.Disconnected].ID)
		require.Equal(t, "node_drain", last[biz.Disconnected].Reason)
		require.Empty(t, tr.windows)
	})
}

func TestTraceSaturation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		tr, ctx := f.traces, t.Context()
		tr.slots = make(chan struct{}, 1)
		event := biz.NewEnvelope(f.session, biz.ConnectEvent, f.clk.Now())
		tr.Connection(ctx, event, "", 0)
		tr.Connection(ctx, event, "", 0)
		f.traceAck <- errors.New("不可写")
		synctest.Wait()
		require.Equal(t, 2.0, testutil.ToFloat64(tr.metrics.TraceFailures))
		tr.Connection(ctx, event, "", 0)
		synctest.Wait()
		f.tasks.Stop()
		tr.Connection(ctx, event, "", 0)
		require.Equal(t, 4.0, testutil.ToFloat64(tr.metrics.TraceFailures))
	})
}
