//go:build integration

package workflow

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	ingress "github.com/linxin2429/Starling/services/rule/internal/service/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

type decisionObservation struct {
	input  wf.Input
	result wf.CommitResult
	err    error
}

type decisionProcessor struct {
	*wf.Engine
	observe func(decisionObservation)
}

func (p *decisionProcessor) Process(ctx context.Context, in wf.Input) (wf.CommitResult, error) {
	r, err := p.Engine.Process(ctx, in)
	p.observe(decisionObservation{input: in, result: r, err: err})
	return r, err
}

func decisionBus(t *testing.T, address string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers = "rule-decision", []string{address}
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	return conn
}

// 两个副本都使用正式的 rule-eval 消费者和入口。独立流只缩短等待重投的时长，不主动 NAK。
func consumeDecision(t *testing.T, bus *mq.Conn, p *decisionProcessor) {
	t.Helper()
	entry := &ingress.Ingress{Partitions: 1, Engine: p}
	spec := entry.Specs()[0]
	require.Equal(t, "rule-eval", spec.Durable)
	spec.AckWait, spec.HandlerTimeout, spec.Concurrency = 3*time.Second, 2*time.Second, 1
	consumer, err := mq.NewConsumer(bus, spec)
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	g, inner := errgroup.WithContext(ctx)
	g.Go(func() error { return consumer.Run(inner) })
	t.Cleanup(func() { stop(); require.NoError(t, g.Wait()) })
	wait, done := context.WithTimeout(ctx, 10*time.Second)
	defer done()
	select {
	case <-consumer.Ready():
	case <-wait.Done():
		t.Fatal("规则副本未就绪")
	}
}

func TestRuleDecisionCrashChild(t *testing.T) {
	cfg := testutil.CrashInput[decisionCase](t)
	hook := &decisionHook{phase: cfg.Phase}
	x := cfg.childRig(t, hook)
	bus := decisionBus(t, cfg.Bus)
	consumeDecision(t, bus, &decisionProcessor{Engine: x.engine, observe: func(o decisionObservation) {
		proof := hook.proof
		proof.Timeout = hook.deadline.Load()
		proof.ClientError = o.err != nil
		if o.err != nil {
			proof.Reason = errorx.ReasonOf(o.err)
		}
		// 实际处理函数尚未把成功或错误交回 mq，不能在此点之前确认原始消息。
		testutil.CrashPoint(cfg.Phase, proof)
	}})
	testutil.CrashReady(cfg.MID)
	<-t.Context().Done()
}

func TestRuleDecisionCrash(t *testing.T) {
	pools := testkit.Open(t)
	vk, err := testutil.StartValkey(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Terminate()) })
	base := decisionCase{
		App: pools.Database.AppDSN, Platform: pools.Database.PlatformDSN, Password: pools.Database.Password,
		Bus: mqtest.StartNATS(t), Valkey: vk.Addr, CachePassword: vk.Password, Epoch: uid(), KEK: make([]byte, 32),
	}
	_, err = rand.Read(base.KEK)
	require.NoError(t, err)
	bus := decisionBus(t, base.Bus)
	require.NoError(t, mq.EnsureStreams(t.Context(), bus.JetStream(),
		mq.EventsStream(0, mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})))
	for _, phase := range []string{decisionBefore, decisionTimeout, decisionUnacked} {
		for round := 1; round <= 3; round++ {
			if !t.Run(fmt.Sprintf("%s/%d", phase, round), func(t *testing.T) {
				c := base
				c.At = clock.Real().Now().UTC().Add(30 * time.Second).Truncate(time.Millisecond)
				c.Phase, c.Tenant, c.Product, c.Source, c.Other, c.MID, c.Route = phase, uid(), uid(), uid(), uid(), uid(), uid()
				c.Command, c.Notice = newDecisionBinding(), newDecisionBinding()
				c.run(t, pools, bus)
			}) {
				return // 失败时保留原断点证据，不继续消费该轮尚未确认的消息。
			}
		}
	}
}

func (c *decisionCase) publish(t *testing.T, bus *mq.Conn) uint64 {
	t.Helper()
	tenant, err := idgen.Parse(c.Tenant)
	require.NoError(t, err)
	product, err := idgen.Parse(c.Product)
	require.NoError(t, err)
	mid, err := idgen.Parse(c.MID)
	require.NoError(t, err)
	at := timestamppb.New(c.At)
	event := &eventv1.DeviceEvent{
		TenantId: c.Tenant, DeviceId: c.Source, ProductId: c.Product, Mid: c.MID, ReceiveTime: at, EventTime: at,
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			ThingModelVersion: 1, SourceEpoch: c.Epoch, SourcePartition: new(uint32(0)), SourceSeq: 1,
			Points: []*eventv1.PropertyPoint{{
				PropertyId: "temp", RuleEligible: new(true), SampleTime: at,
				Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 12}},
			}},
		}},
	}
	pub := mq.NewPublisher(bus, mq.PublisherOptions{Service: "processor"})
	ack, err := pub.Publish(t.Context(), mq.Event{
		Subject: mq.EventSubject(0, mq.EventTypeProp, tenant, product), Type: mq.CETypePropertyReported,
		ID: mid, Tenant: tenant, Time: c.At, Payload: event,
	})
	require.NoError(t, err)
	require.Equal(t, "EVENTS_0", ack.Stream)
	return ack.Sequence
}

func (c *decisionCase) run(t *testing.T, pools *testkit.DB, bus *mq.Conn) {
	t.Helper()
	client := c.cache(t)
	c.writeLatest(t, client, 42, -3*time.Second)
	x := c.instance(t, pools.App, pools.DEK, pools.Platform, client)
	child := testutil.StartCrash(t, "TestRuleDecisionCrashChild", c.Phase, *c)
	var ready string
	child.Ready(t, &ready)
	require.Equal(t, c.MID, ready)
	seq := c.publish(t, bus)
	var proof decisionProof
	child.Wait(t, &proof)
	c.atPoint(t, x, proof, seq)
	checkDecisionAck(t, bus, seq, false)
	child.Kill(t)
	c.afterExit(t, x, proof)

	// 已提交时，派发器可以在消费者重投之前接管。先落下命令 ID，检验重投不能覆盖它。
	var endpoint *decisionEndpoint
	if c.Phase != decisionBefore {
		endpoint = c.dispatch(t, x, proof.IDs)
	}
	// 副本启动前先改变真实依赖。只有尚未提交的输入允许读取新值。
	c.writeLatest(t, client, 73, -2*time.Second)
	observations := make(chan decisionObservation, 1)
	consumeDecision(t, bus, &decisionProcessor{Engine: x.engine, observe: func(o decisionObservation) {
		select {
		case observations <- o:
		default:
		}
	}})
	wait, done := context.WithTimeout(t.Context(), 15*time.Second)
	defer done()
	var out decisionObservation
	select {
	case <-wait.Done():
		t.Fatal("副本未收到原 durable 的重投")
	case out = <-observations:
	}
	require.NoError(t, out.err)
	require.True(t, out.input.Redelivered)
	require.Equal(t, seq, out.input.Position.Sequence)
	require.Equal(t, c.MID, out.input.Envelope.MID)
	require.Equal(t, c.Phase != decisionBefore, out.result.Duplicate)
	require.Len(t, out.result.Executions, 2)
	checkDecisionAck(t, bus, seq, true)
	c.writeLatest(t, client, 99, -time.Second)
	c.reconcile(t, x, proof, out, endpoint)
}

func checkDecisionAck(t *testing.T, bus *mq.Conn, seq uint64, acked bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		c, err := bus.JetStream().Consumer(t.Context(), "EVENTS_0", "rule-eval")
		if err != nil {
			return false
		}
		info := c.CachedInfo()
		if info.Delivered.Stream != seq || info.NumPending != 0 {
			return false
		}
		if acked {
			return info.NumAckPending == 0 && info.AckFloor.Stream == seq
		}
		return info.NumAckPending == 1 && info.AckFloor.Stream == seq-1
	}, 5*time.Second, 20*time.Millisecond)
}
