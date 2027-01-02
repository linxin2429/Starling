//go:build integration

package workflow

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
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
	return publishTo(t, conn, 0, 1)
}

// publishTo 发布一条属于指定分区的上报。
func publishTo(t *testing.T, conn *mq.Conn, partition, partitions int) mq.Event {
	t.Helper()
	event := propertyEvent()
	msg := event.Payload.(*eventv1.DeviceEvent)
	device := idgen.New()
	for mq.Partition(device, partitions) != partition {
		device = idgen.New()
	}
	msg.DeviceId = device.String()
	product, err := idgen.Parse(msg.GetProductId())
	require.NoError(t, err)
	event.Subject = mq.EventSubject(partition, mq.EventTypeProp, event.Tenant, product)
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

// sourceStore 使用真实的数据库登记来源进度。
func sourceStore(t *testing.T) (*wd.Store, func(stream string) int) {
	t.Helper()
	dbs := testkit.Open(t)
	recorder, err := audit.NewRecorder("rule", outbox.NewWriter(outbox.WriterOptions{Service: "rule"}))
	require.NoError(t, err)
	store := wd.NewStore(wd.Options{DB: dbs.App, Audit: recorder})
	// completed 返回登记的连续位置，查询失败时为 -1。
	return store, func(stream string) int {
		n := -1
		if dbs.App.InTx(db.WithTenant(t.Context(), audit.PlatformTenantID), func(ctx context.Context) error {
			return dbs.App.Conn(ctx).Raw("SELECT completed FROM rule_source_progress WHERE stream_name=?", stream).
				Scan(&n).Error
		}) != nil {
			return -1
		}
		return n
	}
}

// startEval 启动只有设备上报消费者的副本。ctx 取消或副本自行退出后，由调用方等待返回的任务组。
func startEval(ctx context.Context, t *testing.T, s *wd.Sources, o *outage) (*Intake, *errgroup.Group) {
	t.Helper()
	m := &Intake{
		Clock: clock.Real(), Journal: s, Capacity: o.capacity, Logger: slog.New(slog.DiscardHandler),
	}
	ingress := Ingress{Engine: o, Partitions: s.Partitions, Intake: m}
	spec := ingress.Specs()[0]
	consumer, err := mq.NewConsumer(s.Bus, spec)
	require.NoError(t, err)
	m.Bind(spec, consumer)
	group, inner := errgroup.WithContext(ctx)
	group.Go(func() error { return m.Run(inner) })
	group.Go(func() error { return consumer.Run(inner) })
	select {
	case <-consumer.Ready():
	case <-inner.Done():
		t.Fatal(group.Wait())
	case <-time.After(20 * time.Second):
		t.Fatal("消费者未就绪")
	}
	return m, group
}

// rebuildEvents 新建或重建一个分区的流，不预建持久消费者。
func rebuildEvents(t *testing.T, conn *mq.Conn, partition int) {
	t.Helper()
	ctx, js, cfg := t.Context(), conn.JetStream(), mq.EventsStream(partition, mq.StreamOptions{})
	if err := js.DeleteStream(ctx, cfg.Name); !errors.Is(err, jetstream.ErrStreamNotFound) {
		require.NoError(t, err)
	}
	require.NoError(t, mq.EnsureStreams(ctx, js, cfg))
}

// prebuild 像 iotctl nats init 一样预建持久消费者。
func prebuild(t *testing.T, conn *mq.Conn, partition int) {
	t.Helper()
	_, err := conn.JetStream().CreateConsumer(t.Context(), mq.EventsStreamNames(partition + 1)[partition], jetstream.ConsumerConfig{
		Durable: "rule-eval", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
		FilterSubjects: []string{mq.EventsFilter()},
	})
	require.NoError(t, err)
}

// roaming 连接到一组代理，断线后按 50 毫秒的间隔重连到能连上的一个。
func roaming(t *testing.T, proxies ...*mqtest.Proxy) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.ReconnectWait = "rule-roaming", 50*time.Millisecond
	cfg.Servers = nil
	for _, p := range proxies {
		cfg.Servers = append(cfg.Servers, "nats://"+p.Addr())
	}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	return conn
}

// 与 NATS 断开期间流被重建并恢复，重新连上的旧副本仍保留着旧流的投递。它处理完也不能登记，随后退出，
// 新流的消息不受影响。
func TestIntakeExitsWhenRenewed(t *testing.T) {
	ctx := t.Context()
	store, completed := sourceStore(t)
	conn := ruleBus(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(conn.NATS().ConnectedUrl(), "nats://"))
	engine := &outage{}
	running, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	m, group := startEval(running, t, &wd.Sources{Store: store, Bus: roaming(t, proxy), Partitions: 1}, engine)
	publishProperty(t, conn)
	require.Eventually(t, func() bool { return engine.attempts.Load() > 0 }, 20*time.Second, 10*time.Millisecond)

	proxy.Cut()
	rebuildEvents(t, conn, 0)
	prebuild(t, conn, 0)
	next := &wd.Sources{Store: store, Bus: conn, Partitions: 1}
	require.ErrorIs(t, next.InspectSource(ctx, "EVENTS_0", "rule-eval"), wf.ErrSourceSealed)
	found, err := next.Sealed(ctx)
	require.NoError(t, err)
	_, err = next.Recover(ctx, found.Digest, "ops-1")
	require.NoError(t, err)

	engine.healthy.Store(true)
	require.Eventually(t, func() bool { return engine.committed.Load() > 0 }, 20*time.Second, 10*time.Millisecond)
	require.Zero(t, completed("EVENTS_0"), "旧流的序号不能记到新流上")
	publishProperty(t, conn)
	proxy.Restore()
	exited := make(chan error, 1)
	go func() { exited <- group.Wait() }()
	require.Eventually(t, func() bool {
		m.alert() // 立即巡检，不等下一分钟
		return len(exited) > 0
	}, 30*time.Second, 50*time.Millisecond)
	require.ErrorIs(t, <-exited, wf.ErrSourceRenewed)
	kept, err := conn.JetStream().Consumer(ctx, "EVENTS_0", "rule-eval")
	require.NoError(t, err)
	require.Zero(t, kept.CachedInfo().AckFloor.Stream, "新流的消息留给重新启动的副本")
	require.Zero(t, completed("EVENTS_0"))
}

// 副本断线后连到另一套 NATS，在那里领取了消息，改正之后没有重新启动。恢复后那边的序号不能记到现有流上。
func TestIntakeExitsWhenMoved(t *testing.T) {
	ctx := t.Context()
	store, completed := sourceStore(t)
	home, other := ruleBus(t), ruleBus(t)
	proxy := func(conn *mq.Conn) *mqtest.Proxy {
		return mqtest.NewProxy(t, strings.TrimPrefix(conn.NATS().ConnectedUrl(), "nats://"))
	}
	near, far := proxy(home), proxy(other)
	far.Cut()
	prebuild(t, other, 0)
	for range 5 {
		publishProperty(t, other)
	}
	engine := &outage{}
	engine.healthy.Store(true)
	running, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	remote := roaming(t, near, far)
	m, group := startEval(running, t, &wd.Sources{Store: store, Bus: remote, Partitions: 1}, engine)
	exited := make(chan error, 1)
	go func() { exited <- group.Wait() }()
	publishProperty(t, home)
	require.Eventually(t, func() bool { return completed("EVENTS_0") == 1 }, 20*time.Second, 10*time.Millisecond)

	engine.healthy.Store(false)
	tried := engine.attempts.Load()
	far.Restore()
	near.Cut()
	require.Eventually(t, func() bool { return engine.attempts.Load() > tried }, 20*time.Second, 10*time.Millisecond)
	operator := &wd.Sources{Store: store, Bus: home, Partitions: 1}
	var found wd.SealedSources
	require.Eventually(t, func() bool {
		m.alert() // 立即巡检，不等下一分钟
		var err error
		found, err = operator.Sealed(ctx)
		return err == nil && len(found.Sources) == 1
	}, 20*time.Second, 50*time.Millisecond)
	near.Restore()
	far.Cut()
	require.Eventually(t, func() bool {
		return strings.HasSuffix(remote.NATS().ConnectedUrl(), near.Addr())
	}, 20*time.Second, 10*time.Millisecond)
	_, err := operator.Recover(ctx, found.Digest, "ops-1")
	require.NoError(t, err)
	engine.healthy.Store(true)
	require.Eventually(t, func() bool {
		return len(exited) > 0 || completed("EVENTS_0") != 1
	}, 20*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, completed("EVENTS_0"), "另一套环境的序号不能记到现有流上")
	require.ErrorIs(t, <-exited, wf.ErrSourceRenewed)
}

// 一个分区的流重建后，重新启动的副本照常处理其他分区。封存分区的消息留到恢复之后登记，不需要再次重启。
func TestIntakeSealedPartition(t *testing.T) {
	for name, prebuilt := range map[string]bool{"消费者已预建": true, "没有消费者": false} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store, completed := sourceStore(t)
			conn := ruleBus(t)
			rebuildEvents(t, conn, 1)
			before := &wd.Sources{Store: store, Bus: conn, Partitions: 2}
			require.NoError(t, before.InspectSource(ctx, "EVENTS_0", "rule-eval"))
			require.NoError(t, before.InspectSource(ctx, "EVENTS_1", "rule-eval"))
			rebuildEvents(t, conn, 0)
			if prebuilt {
				prebuild(t, conn, 0)
				prebuild(t, conn, 1)
			}

			engine := &outage{}
			engine.healthy.Store(true)
			running, stop := context.WithCancel(ctx)
			sources := &wd.Sources{Store: store, Bus: conn, Partitions: 2}
			_, group := startEval(running, t, sources, engine)
			defer func() { stop(); require.NoError(t, group.Wait()) }()
			publishTo(t, conn, 0, 2)
			require.Eventually(t, func() bool { return engine.committed.Load() > 0 }, 20*time.Second, 10*time.Millisecond)
			for want := 1; want <= 3; want++ {
				publishTo(t, conn, 1, 2)
				require.Eventually(t, func() bool { return completed("EVENTS_1") == want }, 20*time.Second, 10*time.Millisecond)
			}
			require.Zero(t, completed("EVENTS_0"))

			found, err := sources.Sealed(ctx)
			require.NoError(t, err)
			require.Len(t, found.Sources, 1)
			_, err = sources.Recover(ctx, found.Digest, "ops-1")
			require.NoError(t, err)
			require.Eventually(t, func() bool { return completed("EVENTS_0") == 1 }, 20*time.Second, 10*time.Millisecond)
		})
	}
}
