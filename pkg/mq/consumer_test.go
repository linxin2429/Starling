package mq

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/pkg/principal"
)

// counter 记录每种 ce-type 的处理次数。
type counter struct {
	mu sync.Mutex
	n  map[string]int
}

func newCounter() *counter { return &counter{n: map[string]int{}} }

func (c *counter) inc(k string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n[k]++
	return c.n[k]
}

func (c *counter) get(k string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[k]
}

func taskEvent(typ string) Event {
	return Event{Subject: TaskSubject("svc", "job"), Type: typ, Tenant: tenantA, Payload: payload(typ)}
}

func baseSpec(h Handler) ConsumerSpec {
	return ConsumerSpec{
		Service: "svc", Durable: "svc-task-job", Streams: []string{StreamTasks},
		AckWait: 2 * time.Second, MaxDeliver: 3,
		Retry:   Backoff{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond},
		Handler: h,
	}
}

// deadLetters 记录 OnDeadLetter 的调用（按 DLQ 原因分类计数）。
type deadLetters struct {
	mu sync.Mutex
	n  map[string]int
}

func (d *deadLetters) record(_ context.Context, class string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.n == nil {
		d.n = map[string]int{}
	}
	d.n[class]++
}

func (d *deadLetters) counts() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.n)
}

func handled(env *testEnv, durable, result string) float64 {
	return testutil.ToFloat64(env.conn.metrics.handled.WithLabelValues(durable, result))
}

func TestConsumerSpecValidate(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ok := func(context.Context, *Delivery) error { return nil }
	tests := []struct {
		name string
		mut  func(*ConsumerSpec)
		want string
	}{
		{"service 非法", func(s *ConsumerSpec) { s.Service = "Svc" }, "服务名"},
		{"durable 非法", func(s *ConsumerSpec) { s.Durable = "a.b" }, "durable 名"},
		{"没有 stream", func(s *ConsumerSpec) { s.Streams = nil }, "stream 列表"},
		{"过滤 subject 非法", func(s *ConsumerSpec) { s.FilterSubjects = []string{"a b"} }, "过滤"},
		{"没有 handler", func(s *ConsumerSpec) { s.Handler = nil }, "handler"},
		{"MaxDeliver 非法", func(s *ConsumerSpec) { s.MaxDeliver = -1 }, "MaxDeliver"},
		{"处理超时超过 AckWait 的 80%", func(s *ConsumerSpec) { s.HandlerTimeout = s.AckWait * 9 / 10 }, "HandlerTimeout"},
		{"BackOff 过长", func(s *ConsumerSpec) { s.BackOff = []time.Duration{time.Second, time.Second, time.Second} }, "BackOff"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			spec := baseSpec(ok)
			tt.mut(&spec)
			_, err := NewConsumer(env.conn, spec)
			require.ErrorContains(t, err, tt.want)
		})
	}
	c, err := NewConsumer(env.conn, ConsumerSpec{Service: "svc", Durable: "d", Streams: []string{"S"}, Handler: ok})
	require.NoError(t, err)
	assert.Equal(t, "mq-consumer-d", c.Name())
	assert.Equal(t, DefaultAckWait, c.spec.AckWait)
	assert.Equal(t, DefaultAckWait/2, c.spec.HandlerTimeout)
	assert.Equal(t, DefaultMaxDeliver, c.spec.MaxDeliver)
	assert.Equal(t, DefaultBatchSize, c.spec.BatchSize)
	assert.Equal(t, 1, c.spec.Concurrency)
	assert.Equal(t, DefaultBackoff(), c.spec.Retry)
	assert.Equal(t, DefaultDedupTTL, c.spec.DedupTTL)
}

func TestConsumerResultSemantics(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	cnt := newCounter()
	var identityErr error
	var idMu sync.Mutex
	h := Route(map[string]Handler{
		"iot.svc.job.ok.v1": func(ctx context.Context, d *Delivery) error {
			p, ok := principal.From(ctx)
			idMu.Lock()
			if !ok || p.ID != "system:svc" || p.TenantID != tenantA.String() || d.Stream() != StreamTasks || d.Sequence() == 0 {
				identityErr = errors.New("处理 ctx 缺少系统主体或租户")
			}
			idMu.Unlock()
			cnt.inc("ok")
			return nil
		},
		"iot.svc.job.retry.v1": func(context.Context, *Delivery) error {
			if cnt.inc("retry") == 1 {
				return Retry(errors.New("限流"), 10*time.Millisecond)
			}
			return nil
		},
		"iot.svc.job.transient.v1": func(context.Context, *Delivery) error {
			if cnt.inc("transient") < 3 {
				return errors.New("下游暂时不可用")
			}
			return nil
		},
		"iot.svc.job.panic.v1": func(context.Context, *Delivery) error {
			if cnt.inc("panic") == 1 {
				panic("意外")
			}
			return nil
		},
		"iot.svc.job.perm.v1": func(context.Context, *Delivery) error {
			cnt.inc("perm")
			return Permanent(errorx.InvalidArgument("BAD_PAYLOAD", "消息体非法"))
		},
		"iot.svc.job.fail.v1": func(context.Context, *Delivery) error {
			cnt.inc("fail")
			return errors.New("始终失败")
		},
	})
	spec := baseSpec(h)
	spec.Concurrency = 4
	var dead deadLetters
	spec.OnDeadLetter = dead.record
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)

	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
	for _, typ := range []string{"ok", "unknown", "retry", "transient", "panic", "perm", "fail"} {
		_, err := pub.Publish(t.Context(), taskEvent("iot.svc.job."+typ+".v1"))
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		return handled(env, spec.Durable, ResultAck) == 4 && handled(env, spec.Durable, ResultDLQ) == 2 &&
			handled(env, spec.Durable, ResultSkipped) == 1
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, 1, cnt.get("ok"))
	assert.Equal(t, 2, cnt.get("retry"))
	assert.Equal(t, 3, cnt.get("transient"))
	assert.Equal(t, 2, cnt.get("panic"))
	assert.Equal(t, 1, cnt.get("perm"), "永久错误不重试")
	assert.Equal(t, 3, cnt.get("fail"), "达到 MaxDeliver 后转入 DLQ")
	assert.InDelta(t, 6, handled(env, spec.Durable, ResultNak), 0)
	assert.InDelta(t, 6, testutil.ToFloat64(env.conn.metrics.redelivered.WithLabelValues(spec.Durable)), 0)
	idMu.Lock()
	require.NoError(t, identityErr)
	idMu.Unlock()

	dlq := streamMsgs(t, env.conn.js, StreamDLQ)
	require.Len(t, dlq, 2)
	reasons := map[string]nats.Header{}
	for _, m := range dlq {
		assert.Equal(t, DLQSubject("svc", spec.Durable), m.Subject)
		reasons[m.Header.Get(HeaderType)] = m.Header
	}
	perm := reasons["iot.svc.job.perm.v1"]
	require.NotNil(t, perm)
	assert.Equal(t, "permanent:BAD_PAYLOAD", perm.Get(HeaderDLQReason))
	assert.Equal(t, "1", perm.Get(HeaderDLQDelivered))
	assert.Equal(t, StreamTasks, perm.Get(HeaderDLQStream))
	assert.Equal(t, spec.Durable, perm.Get(HeaderDLQConsumer))
	assert.Equal(t, TaskSubject("svc", "job"), perm.Get(HeaderDLQSubject))
	assert.NotEmpty(t, perm.Get(HeaderDLQSequence))
	assert.NotEmpty(t, perm.Get(HeaderDLQTime))
	assert.NotEmpty(t, perm.Get(HeaderID), "保留原始头")
	fail := reasons["iot.svc.job.fail.v1"]
	require.NotNil(t, fail)
	assert.Equal(t, DLQReasonMaxDeliver, fail.Get(HeaderDLQReason))
	assert.Equal(t, "3", fail.Get(HeaderDLQDelivered))
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, DLQReasonPermanent)), 0)
	assert.Equal(t, map[string]int{DLQReasonPermanent: 1, DLQReasonMaxDeliver: 1}, dead.counts(),
		"Permanent 与超过 MaxDeliver 各调用一次 OnDeadLetter")
	eventuallyStreamCount(t, env.conn.js, StreamTasks, 0, "WorkQueue 中的消息全部确认或终止")
}

func TestConsumerTracePropagation(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	got := make(chan trace.SpanContext, 1)
	c, err := NewConsumer(env.conn, baseSpec(func(ctx context.Context, _ *Delivery) error {
		got <- trace.SpanContextFromContext(ctx)
		return nil
	}))
	require.NoError(t, err)
	runConsumer(t, c)

	ctx, parent := env.tp.Tracer("test").Start(t.Context(), "api-request")
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(ctx, taskEvent("iot.svc.job.ok.v1"))
	parent.End()
	require.NoError(t, err)
	select {
	case sc := <-got:
		assert.Equal(t, parent.SpanContext().TraceID(), sc.TraceID(), "消费端续接发布端的追踪")
		assert.NotEqual(t, parent.SpanContext().SpanID(), sc.SpanID())
	case <-time.After(5 * time.Second):
		t.Fatal("未收到消息")
	}
	require.Eventually(t, func() bool {
		for _, s := range env.spans.Ended() {
			if s.Name() == "process svc-task-job" && s.SpanKind() == trace.SpanKindConsumer {
				return s.Parent().TraceID() == parent.SpanContext().TraceID()
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
}

func TestConsumerDedup(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	cnt := newCounter()
	store := inbox.NewMemory(nil)
	spec := baseSpec(func(_ context.Context, d *Delivery) error {
		if cnt.inc(d.ID()) == 1 && d.Type() == "iot.svc.job.flaky.v1" {
			return errors.New("首次失败")
		}
		return nil
	})
	spec.Dedup = store
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})

	// 同一 mid 以不同的 Nats-Msg-Id 发布两次（绕过服务端去重窗口，模拟重放 / 窗口外重复）。
	ev := taskEvent("iot.svc.job.ok.v1")
	ev.ID = uuid.Must(uuid.NewV7())
	first, second := ev, ev
	first.MsgID, second.MsgID = "a", "b"
	_, err = pub.Publish(t.Context(), first)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 1 }, 5*time.Second, 10*time.Millisecond)
	_, err = pub.Publish(t.Context(), second)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultSkipped) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 1, cnt.get(ev.ID.String()), "inbox 去重：同一 mid 只处理一次")

	// 处理失败时释放登记，重投后可以再次处理。
	flaky := taskEvent("iot.svc.job.flaky.v1")
	flaky.ID = uuid.Must(uuid.NewV7())
	_, err = pub.Publish(t.Context(), flaky)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return cnt.get(flaky.ID.String()) == 2 }, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 2 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 2, store.Len())
}

// failingDeduper 模拟 inbox 存储故障。
type failingDeduper struct{}

func (failingDeduper) Acquire(context.Context, string, time.Duration) (bool, time.Duration, error) {
	return false, 0, errors.New("valkey 不可用")
}

func (failingDeduper) Complete(context.Context, string, time.Duration) error { return errors.New("x") }

func (failingDeduper) Release(context.Context, string) error { return errors.New("x") }

func TestConsumerDedupStoreFailure(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		failOpen  bool
		wantNak   float64
		wantCalls int
	}{
		// 默认：先退避重投等待存储恢复，最后一次投递跳过去重直接处理，不进 DLQ。
		{"默认在最后一次投递时跳过去重", false, 1, 1},
		{"fail-open 立即跳过去重", true, 0, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := newEnv(t)
			env.ensureStandard(t)
			cnt := newCounter()
			spec := baseSpec(func(context.Context, *Delivery) error { cnt.inc("h"); return nil })
			spec.Dedup = failingDeduper{}
			spec.DedupFailOpen = tt.failOpen
			spec.MaxDeliver = 2
			c, err := NewConsumer(env.conn, spec)
			require.NoError(t, err)
			runConsumer(t, c)
			_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 1 }, 5*time.Second, 10*time.Millisecond)
			assert.Equal(t, tt.wantCalls, cnt.get("h"))
			assert.InDelta(t, tt.wantNak, handled(env, spec.Durable, ResultNak), 0)
			assert.Zero(t, handled(env, spec.Durable, ResultDLQ), "去重存储故障不会使消息进入 DLQ")
			assert.Equal(t, uint64(0), streamCount(t, env.conn.js, StreamDLQ))
		})
	}
}

// releaseFailingDeduper 是 Release 总是失败的内存去重存储：处理失败后租约残留到期满。
type releaseFailingDeduper struct{ *inbox.Memory }

func (releaseFailingDeduper) Release(context.Context, string) error {
	return errors.New("valkey 超时")
}

func TestConsumerDedupLeaseNotLost(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	cnt := newCounter()
	spec := baseSpec(func(context.Context, *Delivery) error {
		if cnt.inc("h") == 1 {
			return errors.New("首次失败")
		}
		return nil
	})
	spec.HandlerTimeout = 300 * time.Millisecond
	spec.MaxDeliver = 5
	spec.Dedup = releaseFailingDeduper{inbox.NewMemory(nil)}
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
	require.NoError(t, err)
	// 首次失败且释放租约失败：重投时判定「处理中」并按剩余租期延迟，租约到期后再次处理成功，消息不会被当作重复丢弃。
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 2, cnt.get("h"))
	assert.Zero(t, handled(env, spec.Durable, ResultSkipped))
	assert.Zero(t, handled(env, spec.Durable, ResultDLQ))
}

func TestConsumerDedupInProgressElsewhere(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	cnt := newCounter()
	store := inbox.NewMemory(nil)
	spec := baseSpec(func(context.Context, *Delivery) error { cnt.inc("h"); return nil })
	spec.MaxDeliver = 5
	spec.Dedup = store
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	// 另一实例正持有同一 mid 的租约（例如窗口外的重复消息正在处理）：本消息延迟重投，租约到期后处理。
	ev := taskEvent("iot.svc.job.ok.v1")
	ev.ID = uuid.Must(uuid.NewV7())
	acquired, _, err := store.Acquire(t.Context(), spec.Durable+":"+ev.ID.String(), 200*time.Millisecond)
	require.NoError(t, err)
	require.True(t, acquired)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), ev)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 1, cnt.get("h"))
	assert.GreaterOrEqual(t, handled(env, spec.Durable, ResultNak), 1.0, "处理中时延迟重投")
	assert.Zero(t, handled(env, spec.Durable, ResultSkipped), "处理中不等于已处理，不得直接确认")
}

// TestConsumerSlowHandlerNoRedelivery 是回归测试：一批消息在本地排队等待处理的时间超过 AckWait 时，
// 消费者对排队消息定期 InProgress，慢但始终成功的 handler 不会引起重投，更不会把消息转入 DLQ。
func TestConsumerSlowHandlerNoRedelivery(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	cnt := newCounter()
	spec := baseSpec(func(ctx context.Context, _ *Delivery) error {
		cnt.inc("h")
		select { // 模拟每条 300ms 的处理耗时：12 条排队合计约 3.6s，远超 AckWait
		case <-time.After(300 * time.Millisecond):
		case <-ctx.Done():
		}
		return nil
	})
	spec.AckWait = time.Second
	spec.HandlerTimeout = 500 * time.Millisecond
	spec.BatchSize = 16
	spec.MaxDeliver = 2
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
	for range 12 {
		_, err := pub.Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 12 }, 15*time.Second, 20*time.Millisecond)
	assert.Equal(t, 12, cnt.get("h"), "每条消息只处理一次")
	assert.Zero(t, testutil.ToFloat64(env.conn.metrics.redelivered.WithLabelValues(spec.Durable)), "没有重投")
	assert.Equal(t, uint64(0), streamCount(t, env.conn.js, StreamDLQ), "没有消息进入 DLQ")
}

func TestConsumerDLQPublishFailureKeepsMessage(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	// 只创建 TASKS，不创建 DLQ：写 DLQ 失败时消息不能丢。
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{})))
	spec := baseSpec(func(context.Context, *Delivery) error { return Permanent(errors.New("坏消息")) })
	spec.MaxDeliver = 100
	spec.DisableAdvisory = true
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultNak) >= 2 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamTasks))

	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, DLQStream(StreamOptions{})))
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultDLQ) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDLQ))
	eventuallyStreamCount(t, env.conn.js, StreamTasks, 0)
}

func TestConsumerDisableDLQ(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	spec := baseSpec(func(context.Context, *Delivery) error { return Permanent(errors.New("坏消息")) })
	spec.DisableDLQ = true
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultTerm) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, uint64(0), streamCount(t, env.conn.js, StreamDLQ))
}

func TestConsumerMaxDeliveriesAdvisory(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	// 不理会 ctx 的 handler 阻塞超过 AckWait：服务端判定超过 MaxDeliver 并发出通告。
	spec := baseSpec(func(context.Context, *Delivery) error {
		started <- struct{}{}
		<-release
		return errors.New("处理超时")
	})
	spec.AckWait = 500 * time.Millisecond
	spec.HandlerTimeout = 100 * time.Millisecond
	spec.MaxDeliver = 1
	var dead deadLetters
	spec.OnDeadLetter = dead.record
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
	require.NoError(t, err)
	<-started
	eventuallyStreamCount(t, env.conn.js, StreamDLQ, 1)
	dlq := streamMsgs(t, env.conn.js, StreamDLQ)
	assert.Equal(t, DLQReasonAdvisory, dlq[0].Header.Get(HeaderDLQReason))
	// 同一通告重复到达（消息仍在源 stream 中）：DLQ 中已有该消息，不重复写入、不重复计数。
	adv := []byte(`{"stream":"TASKS","consumer":"svc-task-job","stream_seq":` + dlq[0].Header.Get(HeaderDLQSequence) + `,"deliveries":1}`)
	c.onAdvisory(&nats.Msg{Data: adv})
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultDLQ), 0)
	assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDLQ))
	close(release)
	// handler 返回后 worker 也会尝试转 DLQ：相同的 Nats-Msg-Id 被去重窗口吸收，只终止消息、不重复计数。
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultTerm) == 1 }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDLQ))
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultDLQ), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, DLQReasonAdvisory)), 0)
	assert.Zero(t, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, DLQReasonMaxDeliver)))
	assert.Equal(t, map[string]int{DLQReasonAdvisory: 2, DLQReasonMaxDeliver: 1}, dead.counts(),
		"通告补转以及命中去重窗口的重复通告、worker 写入均调用 OnDeadLetter（至少一次）")

	// 通告体非法或 stream 未知时忽略。
	c.onAdvisory(&nats.Msg{Data: []byte("{")})
	c.onAdvisory(&nats.Msg{Data: []byte(`{"stream":"NOPE","stream_seq":1}`)})
	c.onAdvisory(&nats.Msg{Data: []byte(`{"stream":"TASKS","stream_seq":999}`)})
}

func TestConsumerGracefulDrain(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	release := make(chan struct{})
	started := make(chan string, 16)
	spec := baseSpec(func(_ context.Context, d *Delivery) error {
		started <- d.ID()
		<-release
		return nil
	})
	spec.BatchSize = 8
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	cancel, done, result := runConsumer(t, c)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
	for range 5 {
		_, err := pub.Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
		require.NoError(t, err)
	}
	<-started // 1 条处理中，其余已拉取到缓冲区或仍在服务端
	cancel()
	select {
	case <-done:
		t.Fatal("在途消息处理完成前不得退出")
	default:
	}
	close(release)
	select {
	case <-done:
		require.NoError(t, result())
	case <-time.After(10 * time.Second):
		t.Fatal("drain 未完成")
	}
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultAck), 0, "在途消息处理完成后确认")
	// 未开始处理的消息交还服务端，不丢失。Ack 不等待服务端应答，WorkQueue 流删除已确认消息是异步的，
	// 因此最终状态用 Eventually 断言；交还的消息未被确认，计数不会低于 4。
	eventuallyStreamCount(t, env.conn.js, StreamTasks, 4)
}

func TestConsumerPartitionsAndFilter(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	var mu sync.Mutex
	seen := map[string]bool{}
	spec := ConsumerSpec{
		Service: "device", Durable: "device-status", Streams: EventsStreamNames(2),
		FilterSubjects:  []string{EventTypeFilter(EventTypeStatus)},
		MetricsInterval: 20 * time.Millisecond,
		Handler: func(_ context.Context, d *Delivery) error {
			mu.Lock()
			seen[d.Stream()] = true
			mu.Unlock()
			return nil
		},
	}
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "processor"})
	for p := range 2 {
		for _, typ := range []string{EventTypeStatus, EventTypeProp} {
			_, err := pub.Publish(t.Context(), Event{
				Subject: EventSubject(p, typ, tenantA, productA), Type: "iot.device.status.changed.v1",
				Tenant: tenantA, Payload: payload("x"),
			})
			require.NoError(t, err)
		}
	}
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 2 }, 5*time.Second, 10*time.Millisecond)
	mu.Lock()
	assert.Equal(t, map[string]bool{"EVENTS_0": true, "EVENTS_1": true}, seen)
	mu.Unlock()
	require.Eventually(t, func() bool {
		return testutil.CollectAndCount(env.conn.metrics.pending) == 2 &&
			testutil.ToFloat64(env.conn.metrics.ackPending.WithLabelValues("EVENTS_0", spec.Durable)) == 0
	}, 5*time.Second, 10*time.Millisecond)
}

func TestConsumerRunErrors(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ok := func(context.Context, *Delivery) error { return nil }
	ensureErrors := func() float64 {
		return testutil.ToFloat64(env.conn.metrics.ensureErrors.WithLabelValues("svc-task-job"))
	}

	// stream 不存在：确保失败按退避重试、计数，不返回错误；ctx 取消时正常退出。
	c, err := NewConsumer(env.conn, baseSpec(ok))
	require.NoError(t, err)
	c.ensureRetry = Backoff{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	require.Eventually(t, func() bool { return ensureErrors() >= 2 }, 5*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err, "确保期间 ctx 取消时正常退出")
	case <-time.After(5 * time.Second):
		t.Fatal("ctx 取消后 Run 未返回")
	}

	env.ensureStandard(t)
	// WorkQueue 流上已有不带过滤的 consumer：服务端拒绝再创建（MQ-46），退避重试直到冲突解除。
	_, err = env.conn.js.CreateOrUpdateConsumer(t.Context(), StreamTasks, jetstream.ConsumerConfig{Durable: "other"})
	require.NoError(t, err)
	c, err = NewConsumer(env.conn, baseSpec(ok))
	require.NoError(t, err)
	c.ensureRetry = Backoff{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond}
	before := ensureErrors()
	ctx, cancel = context.WithCancel(t.Context())
	go func() { done <- c.Run(ctx) }()
	require.Eventually(t, func() bool { return ensureErrors() >= before+2 }, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, env.conn.js.DeleteConsumer(t.Context(), StreamTasks, "other"))
	require.Eventually(t, func() bool {
		_, err := env.conn.js.Consumer(t.Context(), StreamTasks, c.spec.Durable)
		return err == nil
	}, 5*time.Second, 5*time.Millisecond, "冲突解除后退避重试成功")
	cancel()
	require.NoError(t, <-done)
	require.NoError(t, env.conn.js.DeleteConsumer(t.Context(), StreamTasks, c.spec.Durable))

	// 运行中 durable 被删除：Run 返回错误，交由 app 触发进程退出。
	c, err = NewConsumer(env.conn, baseSpec(ok))
	require.NoError(t, err)
	_, stopped, result := runConsumer(t, c)
	// 创建 durable 的响应仍在返回途中就删除它，属于启动阶段失败，确保逻辑会重试。
	// 等服务端看到首次拉取，保证这里覆盖的是运行期间删除。
	require.Eventually(t, func() bool {
		durable, err := env.conn.js.Consumer(t.Context(), StreamTasks, c.spec.Durable)
		return err == nil && durable.CachedInfo().NumWaiting > 0
	}, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, env.conn.js.DeleteConsumer(t.Context(), StreamTasks, c.spec.Durable))
	select {
	case <-stopped:
		require.Error(t, result())
	case <-time.After(15 * time.Second):
		t.Fatal("durable 被删除后 Run 未返回")
	}
}

func TestDeliveryInProgress(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	errs := make(chan error, 1)
	c, err := NewConsumer(env.conn, baseSpec(func(_ context.Context, d *Delivery) error {
		errs <- d.InProgress()
		return nil
	}))
	require.NoError(t, err)
	runConsumer(t, c)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
	require.NoError(t, err)
	select {
	case err := <-errs:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("未收到消息")
	}
}

// fakeJSConsumer 模拟拉取与查询 durable 出错的 jetstream.Consumer（其余方法不会被调用）。
type fakeJSConsumer struct {
	jetstream.Consumer
	fetchErr error
	infoErr  error
	fetches  chan struct{}
}

func (f *fakeJSConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	select {
	case f.fetches <- struct{}{}:
	default:
	}
	return nil, f.fetchErr
}

func (f *fakeJSConsumer) Info(context.Context) (*jetstream.ConsumerInfo, error) {
	return nil, f.infoErr
}

func TestConsumerFetchErrors(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	c, err := NewConsumer(env.conn, baseSpec(func(context.Context, *Delivery) error { return nil }))
	require.NoError(t, err)
	tests := []struct {
		name      string
		fetchErr  error
		infoErr   error
		wantFatal bool
	}{
		{"durable 已删除", jetstream.ErrConsumerDeleted, nil, true},
		{"无应答方且 durable 不存在", nats.ErrNoResponders, jetstream.ErrConsumerNotFound, true},
		{"无应答方且 stream 不存在", nats.ErrNoResponders, jetstream.ErrStreamNotFound, true},
		{"无应答方但 durable 存在", nats.ErrNoResponders, nil, false},
		{"leader 切换", jetstream.ErrConsumerLeadershipChanged, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cons := &fakeJSConsumer{fetchErr: tt.fetchErr, infoErr: tt.infoErr, fetches: make(chan struct{}, 1)}
			got := c.fatalFetchError(t.Context(), cons, tt.fetchErr)
			assert.Equal(t, tt.wantFatal, got != nil)

			// fetchLoop：不可恢复的错误立即返回；暂时性错误等待后重试，ctx 取消时正常退出。
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			q := newMsgQueue(1)
			done := make(chan error, 1)
			go func() { done <- c.fetchLoop(ctx, cons, q) }()
			<-cons.fetches
			if !tt.wantFatal {
				cancel()
				q.close()
			}
			select {
			case err := <-done:
				assert.Equal(t, tt.wantFatal, err != nil)
			case <-time.After(5 * time.Second):
				t.Fatal("fetchLoop 未返回")
			}
		})
	}
}

// queueMsg 是只用于队列测试的消息（其余方法不会被调用）。
type queueMsg struct {
	jetstream.Msg
	id int
}

// TestMsgQueuePopAfterCancel 是回归测试：ctx 取消后，即使队列尚未关闭，
// pop 也必须同步感知取消、不再弹出排队消息，剩余消息全部由 close 交还。
func TestMsgQueuePopAfterCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	q := newMsgQueue(1)
	for i := range 3 {
		require.True(t, q.push(queueMsg{id: i}))
	}
	items := q.pop(ctx, nil, 0)
	require.Len(t, items, 1)
	assert.Equal(t, 0, items[0].msg.(queueMsg).id)

	cancel()
	assert.Nil(t, q.pop(ctx, nil, 0), "ctx 已取消：不再弹出排队消息")
	assert.Len(t, q.waiting(), 2)

	// 阻塞在空队列上的 pop 由 close 唤醒。
	q2 := newMsgQueue(1)
	done := make(chan bool, 1)
	go func() { done <- q2.pop(t.Context(), nil, 0) != nil }()
	q2.close()
	select {
	case ok := <-done:
		assert.False(t, ok)
	case <-time.After(5 * time.Second):
		t.Fatal("close 未唤醒 pop")
	}
	assert.False(t, q2.push(queueMsg{}), "关闭后不再接收消息")

	rest := q.close()
	require.Len(t, rest, 2)
	assert.Equal(t, 1, rest[0].msg.(queueMsg).id)
	assert.Equal(t, 2, rest[1].msg.(queueMsg).id)
}

// scriptedDeduper 按顺序返回预设的 Acquire 结果，并记录 Complete / Release。
type scriptedDeduper struct {
	mu        sync.Mutex
	acquires  []scriptedAcquire
	calls     int
	completed int
	released  int
}

type scriptedAcquire struct {
	acquired   bool
	inProgress time.Duration
}

func (s *scriptedDeduper) Acquire(context.Context, string, time.Duration) (bool, time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.acquires[min(s.calls, len(s.acquires)-1)]
	s.calls++
	return r.acquired, r.inProgress, nil
}

func (s *scriptedDeduper) Complete(context.Context, string, time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completed++
	return nil
}

func (s *scriptedDeduper) Release(context.Context, string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.released++
	return nil
}

// inProgressMsg 记录 InProgress 调用次数的消息（其余方法不会被调用）。
type inProgressMsg struct {
	jetstream.Msg
	n *int
}

func (m inProgressMsg) InProgress() error { *m.n++; return nil }

// TestConsumerDedupBusy 覆盖 inbox 判定「处理中」时的处理：延迟以 HandlerTimeout 为上限；
// 最后一次投递时先等待租约结束再判定一次，避免把可能已由别处处理成功的消息误转 DLQ。
func TestConsumerDedupBusy(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	busy := scriptedAcquire{inProgress: 24 * time.Hour} // 异常的剩余租期（如被「已完成」的保留期覆盖）
	tests := []struct {
		name           string
		delivered      uint64
		acquires       []scriptedAcquire
		wantErr        error
		wantCalls      int
		wantInProgress int
		wantAcquires   int
	}{
		{"非最后一次投递：延迟重投", 1, []scriptedAcquire{busy}, errDedupBusy, 0, 0, 1},
		{"最后一次投递：等待后已完成则按重复确认", 3, []scriptedAcquire{{inProgress: time.Millisecond}, {}}, errDuplicate, 0, 1, 2},
		{"最后一次投递：等待后取得租约则处理", 3, []scriptedAcquire{{inProgress: time.Millisecond}, {acquired: true}}, nil, 1, 1, 2},
		{"最后一次投递：等待后仍在处理中", 3, []scriptedAcquire{{inProgress: time.Millisecond}}, errDedupBusy, 0, 1, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			dedup := &scriptedDeduper{acquires: tt.acquires}
			spec := baseSpec(func(context.Context, *Delivery) error { calls++; return nil })
			spec.MaxDeliver = 3
			spec.HandlerTimeout = 50 * time.Millisecond
			spec.AckWait = time.Second
			spec.Dedup = dedup
			c, err := NewConsumer(env.conn, spec)
			require.NoError(t, err)
			inProgress := 0
			d := &Delivery{
				Message: Message{Subject: TaskSubject("svc", "job"), Header: nats.Header{HeaderID: []string{uuid.NewString()}}},
				msg:     inProgressMsg{n: &inProgress},
				meta:    &jetstream.MsgMetadata{NumDelivered: tt.delivered},
			}
			err = c.handle(t.Context(), d)
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}
			if errors.Is(err, errDedupBusy) {
				delay, ok := RetryDelay(err)
				require.True(t, ok)
				// Retry.Delay(1) 带抖动，取值不超过 Retry.Base。
				assert.LessOrEqual(t, delay, c.spec.HandlerTimeout+c.spec.Retry.Base, "延迟以 HandlerTimeout 为上限")
			}
			assert.Equal(t, tt.wantCalls, calls)
			assert.Equal(t, tt.wantInProgress, inProgress, "等待后续期")
			assert.Equal(t, tt.wantAcquires, dedup.calls)
		})
	}
}

// TestConsumerDuplicateDLQStillCallsOnDeadLetter 回归 0038 窗口：消息首次写入 DLQ 后、
// 回调执行或 Term 前进程退出，重投（deadLetter）或通告补转（onAdvisory）命中 DLQ 去重窗口时，
// 仍必须触发 OnDeadLetter（至少一次），同时不重复写入 DLQ、不重复计入 DLQ 指标。
func TestConsumerDuplicateDLQStillCallsOnDeadLetter(t *testing.T) {
	t.Parallel()
	prepublishDLQ := func(t *testing.T, env *testEnv, stream string, seq uint64, durable string) {
		t.Helper()
		msg := &nats.Msg{
			Subject: DLQSubject("svc", durable),
			Header: nats.Header{
				HeaderMsgID: []string{"dlq-" + stream + "-" + strconv.FormatUint(seq, 10) + "-" + durable},
			},
			Data: []byte("prior-dlq"),
		}
		ack, err := env.conn.js.PublishMsg(t.Context(), msg)
		require.NoError(t, err)
		require.False(t, ack.Duplicate)
	}

	t.Run("deadLetter 命中去重窗口仍触发回调", func(t *testing.T) {
		t.Parallel()
		env := newEnv(t)
		env.ensureStandard(t)
		pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
		ack, err := pub.Publish(t.Context(), taskEvent("iot.svc.job.perm.v1"))
		require.NoError(t, err)

		spec := baseSpec(func(context.Context, *Delivery) error {
			return Permanent(errorx.InvalidArgument("BAD_PAYLOAD", "消息体非法"))
		})
		var dead deadLetters
		spec.OnDeadLetter = dead.record
		// 模拟上一实例写入 DLQ 成功后、执行 OnDeadLetter 与 Term 前崩溃退出。
		prepublishDLQ(t, env, StreamTasks, ack.Sequence, spec.Durable)

		c, err := NewConsumer(env.conn, spec)
		require.NoError(t, err)
		runConsumer(t, c)

		require.Eventually(t, func() bool {
			return handled(env, spec.Durable, ResultTerm) == 1
		}, 5*time.Second, 10*time.Millisecond)
		eventuallyStreamCount(t, env.conn.js, StreamTasks, 0)
		assert.Equal(t, map[string]int{DLQReasonPermanent: 1}, dead.counts(),
			"重复写入 DLQ 时仍须至少调用一次 OnDeadLetter")
		assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDLQ), "不重复写入 DLQ")
		assert.Zero(t, handled(env, spec.Durable, ResultDLQ), "不重复计入 ResultDLQ")
		assert.Zero(t, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, DLQReasonPermanent)),
			"不重复计入 DLQ 指标")
	})

	t.Run("onAdvisory 命中去重窗口仍触发回调", func(t *testing.T) {
		t.Parallel()
		env := newEnv(t)
		env.ensureStandard(t)
		// 发布到不匹配 durable 过滤的 subject，避免消费者拉取该消息，只用于构造源流序号。
		pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
		ack, err := pub.Publish(t.Context(), Event{
			Subject: TaskSubject("svc", "other"), Type: "iot.svc.other.fail.v1",
			Tenant: tenantA, Payload: payload("other"),
		})
		require.NoError(t, err)

		spec := baseSpec(func(context.Context, *Delivery) error { return nil })
		spec.FilterSubjects = []string{TaskSubject("svc", "job")}
		var dead deadLetters
		spec.OnDeadLetter = dead.record
		// 模拟最后一次投递写入 DLQ 成功后、执行 OnDeadLetter 与 Term 前崩溃退出，随后服务端发出通告。
		prepublishDLQ(t, env, StreamTasks, ack.Sequence, spec.Durable)

		c, err := NewConsumer(env.conn, spec)
		require.NoError(t, err)
		runConsumer(t, c)
		<-c.Ready()

		adv := []byte(`{"stream":"TASKS","consumer":"` + spec.Durable + `","stream_seq":` +
			strconv.FormatUint(ack.Sequence, 10) + `,"deliveries":3}`)
		c.onAdvisory(&nats.Msg{Data: adv})

		assert.Equal(t, map[string]int{DLQReasonAdvisory: 1}, dead.counts(),
			"通告补转命中去重窗口时仍须至少调用一次 OnDeadLetter")
		assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDLQ), "不重复写入 DLQ")
		assert.Zero(t, handled(env, spec.Durable, ResultDLQ), "不重复计入 ResultDLQ")
		assert.Zero(t, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, DLQReasonAdvisory)),
			"不重复计入 DLQ 指标")
	})
}
