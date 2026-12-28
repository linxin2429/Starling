//go:build integration

package workflow

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type outage struct {
	capture
	full, healthy, redelivered, waiting, scope    atomic.Bool
	attempts, committed, receipts, losses, timers atomic.Int64
}

func (o *outage) Process(_ context.Context, in wf.Input) (wf.CommitResult, error) {
	o.attempts.Add(1)
	if in.Redelivered {
		o.redelivered.Store(true)
	}
	if o.waiting.Load() {
		return wf.CommitResult{}, wf.ErrSourceBacklog
	}
	if o.scope.Load() {
		return wf.CommitResult{}, errorx.FailedPrecondition("RULE_SCOPE_INCOMPLETE", "适用范围证据暂时缺失")
	}
	if !o.healthy.Load() {
		return wf.CommitResult{}, errorx.Unavailable(errorx.ReasonUnavailable, "依赖暂时不可用")
	}
	o.committed.Add(1)
	return wf.CommitResult{}, nil
}

func (o *outage) ObserveTimer(context.Context, wf.TimerProof) error {
	o.timers.Add(1)
	return nil
}

func (o *outage) capacity(context.Context) error {
	if o.full.Load() {
		return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "达到预留上限")
	}
	return nil
}

func (*outage) InspectSource(context.Context, string, string) error { return nil }

func (o *outage) RecordSource(_ context.Context, _, _ string, items []wf.SourceReceipt) error {
	for _, item := range items {
		if item.Lost {
			o.losses.Add(1)
		} else {
			o.receipts.Add(1)
		}
	}
	return nil
}

func ruleBus(t *testing.T) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers = "rule-consumers", []string{mqtest.StartNATS(t)}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	opts := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(), mq.EventsStream(0, opts),
		mq.DomainStream(opts), mq.TimerStream(opts), mq.DLQStream(opts)))
	return conn
}

func startIntake(t *testing.T, conn *mq.Conn, o *outage) *Intake {
	t.Helper()
	m := &Intake{Clock: clock.Real(), Journal: o, Capacity: o.capacity}
	ingress := Ingress{Engine: o, Partitions: 1, Intake: m}
	specs := ingress.Specs()
	require.Len(t, specs, 5)
	consumers := make([]*mq.Consumer, 0, len(specs))
	for i := range specs {
		c, err := mq.NewConsumer(conn, specs[i])
		require.NoError(t, err)
		m.Bind(specs[i], c)
		consumers = append(consumers, c)
	}
	ctx, stop := context.WithCancel(t.Context())
	group, inner := errgroup.WithContext(ctx)
	t.Cleanup(func() { stop(); require.NoError(t, group.Wait()) })
	group.Go(func() error { return m.Run(inner) })
	for _, consumer := range consumers {
		group.Go(func() error { return consumer.Run(inner) })
	}
	wait, done := context.WithTimeout(ctx, 20*time.Second)
	defer done()
	for _, c := range consumers {
		select {
		case <-c.Ready():
		case <-wait.Done():
			t.Fatalf("%s 未就绪", c.Name())
		}
	}
	return m
}

func publishProperty(t *testing.T, conn *mq.Conn) mq.Event {
	t.Helper()
	event := propertyEvent()
	msg := event.Payload.(*eventv1.DeviceEvent)
	product, err := idgen.Parse(msg.GetProductId())
	require.NoError(t, err)
	event.Subject = mq.EventSubject(0, mq.EventTypeProp, event.Tenant, product)
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	_, err = pub.Publish(t.Context(), event)
	require.NoError(t, err)
	return event
}

// 实际跨过 30 秒 AckWait，消费端本地续期期间不耗尽五次投递。归档保护不能阻断独立的定时器回证。
func TestIntakeHoldAcrossAckWait(t *testing.T) {
	conn := ruleBus(t)
	ctx := t.Context()
	out := &outage{}
	control := startIntake(t, conn, out)
	event := publishProperty(t, conn)
	require.Eventually(t, func() bool { return out.attempts.Load() > 0 }, 5*time.Second, 10*time.Millisecond)
	started := clock.Real().Now()
	require.Eventually(t, func() bool { return clock.Real().Since(started) > 31*time.Second }, 35*time.Second, 100*time.Millisecond)
	require.Greater(t, out.attempts.Load(), int64(5))
	require.False(t, out.redelivered.Load())
	require.Zero(t, out.committed.Load())
	require.Zero(t, out.losses.Load())
	js := conn.JetStream()
	consumer, err := js.Consumer(ctx, "EVENTS_0", "rule-eval")
	require.NoError(t, err)
	require.Equal(t, 1, consumer.CachedInfo().NumAckPending)
	require.Zero(t, consumer.CachedInfo().NumRedelivered)
	out.full.Store(true)
	control.update(ctx)
	out.healthy.Store(true)
	fire, tenant := idgen.New(), idgen.New()
	scheduler := mq.NewPublisher(conn, mq.PublisherOptions{Service: "scheduler"})
	_, err = scheduler.Publish(ctx, mq.Event{
		ID: fire, Tenant: tenant, Subject: mq.TimerSubject("rule", "wait"), Type: mq.CETypeTimerFired, Time: now(),
		Payload: &eventv1.TimerFired{
			TenantId: tenant.String(), Owner: "rule", Kind: "wait", Key: uid(), FireId: fire.String(), Version: 3,
			Payload: []byte("proof"), ScheduleTime: stamp(), FireTime: stamp(),
		},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return out.timers.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.Zero(t, out.committed.Load())
	out.scope.Store(true)
	attempts := out.attempts.Load()
	out.full.Store(false)
	require.Eventually(t, func() bool { return out.attempts.Load() > attempts+1 }, 8*time.Second, 50*time.Millisecond)
	require.Zero(t, out.committed.Load())
	require.Zero(t, out.receipts.Load())
	require.False(t, out.redelivered.Load())
	out.scope.Store(false)
	require.Eventually(t, func() bool { return out.receipts.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 1, out.committed.Load())
	require.False(t, out.redelivered.Load())
	dlq, err := js.Stream(ctx, mq.StreamDLQ)
	require.NoError(t, err)
	require.Zero(t, dlq.CachedInfo().State.Msgs)
	malformed, err := mq.NewBuilder("processor", clock.Real(), idgen.V7{}).Build(ctx, new(propertyEvent()))
	require.NoError(t, err)
	malformed.Subject = event.Subject
	malformed.Data = []byte{0xff}
	_, err = js.PublishMsg(ctx, malformed)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, e := dlq.Info(ctx)
		return e == nil && info.State.Msgs == 1 && out.losses.Load() == 1
	}, 5*time.Second, 25*time.Millisecond)
	require.EqualValues(t, 1, out.committed.Load())
}

// 前序积压跨过五次投递预算时必须保留最后一次投递，不能把后来消息隔离成坏消息。
func TestIntakeBacklogBeyondMaxDeliver(t *testing.T) {
	conn := ruleBus(t)
	out := &outage{}
	out.waiting.Store(true)
	out.healthy.Store(true)
	startIntake(t, conn, out)
	publishProperty(t, conn)
	require.Eventually(t, func() bool {
		return out.attempts.Load() > deliveryBudget
	}, 40*time.Second, 100*time.Millisecond)
	require.True(t, out.redelivered.Load())
	require.Zero(t, out.losses.Load())
	require.Zero(t, out.committed.Load())
	out.waiting.Store(false)
	require.Eventually(t, func() bool {
		floor, err := conn.ConsumerAckFloor(t.Context(), "EVENTS_0", "rule-eval")
		return err == nil && floor == 1
	}, 8*time.Second, 50*time.Millisecond)
	require.EqualValues(t, 1, out.receipts.Load())
	require.EqualValues(t, 1, out.committed.Load())
	info, err := conn.JetStream().Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	require.Zero(t, info.CachedInfo().State.Msgs)
}
