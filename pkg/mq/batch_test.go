package mq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/pkg/principal"
)

func batchSpec(h BatchHandler) ConsumerSpec {
	spec := baseSpec(nil)
	spec.BatchHandler = h
	spec.DisableAdvisory = true
	spec.MaxBatch = 4
	spec.MaxWait = 250 * time.Millisecond
	spec.BatchSize = 2
	return spec
}

func TestBatchHandlerValidation(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		mutate func(*ConsumerSpec)
		want   string
	}{
		{"两个处理器", func(s *ConsumerSpec) { s.Handler = func(context.Context, *Delivery) error { return nil } }, "handler"},
		{"批量 inbox", func(s *ConsumerSpec) { s.Dedup = inbox.NewMemory(nil) }, "Dedup"},
		{"批大小", func(s *ConsumerSpec) { s.MaxBatch = 0 }, "MaxBatch"},
		{"等待上限", func(s *ConsumerSpec) { s.MaxWait = -1 }, "MaxWait"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := batchSpec(func(context.Context, []*Delivery) []error { return nil })
			tt.mutate(&spec)
			_, err := NewConsumer(nil, spec)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestInvokeBatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ds := []*Delivery{{}, {}}
		for _, tt := range []struct {
			name string
			h    BatchHandler
			want string
		}{
			{"长度错误", func(context.Context, []*Delivery) []error { return []error{nil} }, "返回 1 个结果"},
			{"崩溃", func(context.Context, []*Delivery) []error { panic("boom") }, "panic"},
			{"整批超时", func(ctx context.Context, _ []*Delivery) []error {
				<-ctx.Done()
				return []error{ctx.Err(), ctx.Err()}
			}, context.DeadlineExceeded.Error()},
		} {
			c := &Consumer{spec: batchSpec(tt.h).withDefaults()}
			errs := c.invokeBatch(t.Context(), ds)
			require.Len(t, errs, len(ds), tt.name)
			for _, err := range errs {
				require.ErrorContains(t, err, tt.want, tt.name)
			}
		}
	})
}

func TestBatchHandlerResults(t *testing.T) {
	t.Parallel()
	for _, disable := range []bool{false, true} {
		name := "DLQ"
		if disable {
			name = "Term"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkBatchResults(t, newEnv(t), disable)
		})
	}
}

func checkBatchResults(t *testing.T, env *testEnv, disable bool) {
	t.Helper()
	ctx := t.Context()
	conn := env.conn
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
	pub := NewPublisher(conn, PublisherOptions{Service: "svc"})
	traces := make(map[uint64]trace.TraceID)
	tenants := make(map[uint64]uuid.UUID)
	for range 5 {
		parent, span := env.tp.Tracer("test").Start(ctx, "send")
		ev := taskEvent("iot.svc.job.run.v1")
		ev.Tenant = uuid.Must(uuid.NewV7())
		ack, err := pub.Publish(parent, ev)
		span.End()
		require.NoError(t, err)
		traces[ack.Sequence] = span.SpanContext().TraceID()
		tenants[ack.Sequence] = ev.Tenant
	}
	var batches [][]uint64
	spec := batchSpec(func(ctx context.Context, ds []*Delivery) []error {
		p, ok := principal.From(ctx)
		assert.True(t, ok && p.ID == "system:svc" && p.TenantID == "", "跨租户批次不能继承第一条消息的租户")
		end, ok := ctx.Deadline()
		assert.True(t, ok)
		results := make([]error, len(ds))
		seqs := make([]uint64, len(ds))
		for i, d := range ds {
			seq := d.Sequence()
			seqs[i] = seq
			item := d.Context(ctx)
			p, ok := principal.From(item)
			assert.True(t, ok && p.ID == "system:svc" && p.TenantID == tenants[seq].String())
			assert.Equal(t, traces[seq], trace.SpanContextFromContext(item).TraceID())
			until, ok := item.Deadline()
			assert.True(t, ok && until.Equal(end))
			results[i] = batchResult(d)
		}
		batches = append(batches, seqs)
		return results
	})
	spec.MaxDeliver = 2
	spec.DisableDLQ = disable
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	require.NotEmpty(t, batches)
	assert.Equal(t, []uint64{1, 2, 3, 4}, batches[0], "允许跨两次 Fetch 凑满一批")
	assert.Less(t, len(batches[len(batches)-1]), spec.MaxBatch, "不满一批按 MaxWait 交付")
	var links []trace.TraceID
	for _, span := range env.spans.Ended() {
		if span.SpanKind() == trace.SpanKindConsumer {
			for _, link := range span.Links() {
				links = append(links, link.SpanContext.TraceID())
			}
			break
		}
	}
	require.Len(t, links, 4)
	for i, link := range links {
		assert.Equal(t, traces[batches[0][i]], link)
	}
	assertBatchHandled(t, env, spec)
}

func batchResult(d *Delivery) error {
	switch d.Sequence() {
	case 2:
		if d.NumDelivered() == 1 {
			return Retry(errors.New("限流"), 10*time.Millisecond)
		}
	case 3:
		return Permanent(errors.New("永久错误"))
	case 4:
		return ErrSkip
	case 5:
		return errors.New("超过重试上限")
	}
	return nil
}

func assertBatchHandled(t *testing.T, env *testEnv, spec ConsumerSpec) {
	t.Helper()
	result := ResultDLQ
	if spec.DisableDLQ {
		result = ResultTerm
	}
	for k, v := range map[string]float64{ResultAck: 2, ResultSkipped: 1, ResultNak: 2, result: 2} {
		assert.InDelta(t, v, handled(env, spec.Durable, k), 0, k)
	}
	dlq := streamMsgs(t, env.conn.js, StreamDLQ)
	if spec.DisableDLQ {
		assert.Empty(t, dlq)
		return
	}
	require.Len(t, dlq, 2)
	assert.Equal(t, DLQReasonPermanent, dlq[0].Header.Get(HeaderDLQReason))
	assert.Equal(t, "3", dlq[0].Header.Get(HeaderDLQSequence))
	assert.Equal(t, DLQReasonMaxDeliver, dlq[1].Header.Get(HeaderDLQReason))
	assert.Equal(t, "5", dlq[1].Header.Get(HeaderDLQSequence))
}

func TestBatchGatherRenewal(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	conn := env.conn
	require.NoError(t, EnsureStreams(t.Context(), conn.js, TasksStream(StreamOptions{})))
	var total atomic.Int32
	spec := batchSpec(func(_ context.Context, ds []*Delivery) []error {
		total.Add(int32(len(ds)))
		for _, d := range ds {
			assert.Equal(t, uint64(1), d.NumDelivered())
		}
		return make([]error, len(ds))
	})
	spec.AckWait = 700 * time.Millisecond
	spec.MaxWait = 3 * spec.AckWait
	spec.BatchSize = 8 // 尚未完成的拉取请求可以立即收到超过 AckWait 后的重投
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	publishTasks(t, conn, 1)
	stop := startConsumer(t, c)
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	assert.Equal(t, int32(1), total.Load(), "凑批超过多个 AckWait 不重投")
	assert.Zero(t, testutil.ToFloat64(conn.metrics.redelivered.WithLabelValues(spec.Durable)))
}
