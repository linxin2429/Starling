package mq

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/principal"
)

func TestDeliveryTenantHeader(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse("0190f3f0-0000-7000-8000-00000000a1b2")
	for _, tt := range []struct {
		name   string
		values []string
		want   string
	}{
		{"平台事件", nil, ""},
		{"完整租户", []string{id.String()}, id.String()},
		{"重复", []string{id.String(), id.String()}, ""},
		{"冲突", []string{id.String(), uuid.Nil.String()}, ""},
		{"零值", []string{uuid.Nil.String()}, ""},
		{"大小写不规范", []string{strings.ToUpper(id.String())}, ""},
		{"紧凑形式", []string{strings.ReplaceAll(id.String(), "-", "")}, ""},
		{"非法值", []string{"invalid"}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := &Delivery{service: "svc", Message: Message{Header: nats.Header{HeaderTenant: tt.values}}}
			p, ok := principal.From(d.Context(t.Context()))
			require.True(t, ok)
			assert.Equal(t, tt.want, p.TenantID)
			if tt.want == "" {
				assert.Equal(t, uuid.Nil, d.Tenant())
			} else {
				assert.Equal(t, id, d.Tenant())
			}
		})
	}
}

func TestConsumerQuarantinesBrokenHeaders(t *testing.T) {
	t.Parallel()
	checkBrokenHeaders(t, newEnv(t))
}

func checkBrokenHeaders(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
	pub := NewPublisher(conn, PublisherOptions{Service: "svc"})
	spec := baseSpec(func(ctx context.Context, d *Delivery) error {
		assert.Equal(t, uuid.Nil, d.Tenant())
		p, ok := principal.From(ctx)
		assert.True(t, ok && p.TenantID == "")
		return Permanent(errors.New("缺少事件身份"))
	})
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	subject := TaskSubject("svc", "job")
	messages := []*nats.Msg{
		{Subject: subject, Data: []byte{0, 1, 2}},
		{Subject: subject, Data: []byte{3, 4}, Header: nats.Header{
			HeaderTenant: {tenantA.String(), uuid.Nil.String()}, HeaderType: {"iot.svc.job.run.v1"},
			HeaderDLQSubject: {"dom.iam.permission.changed"}, HeaderDLQConsumer: {"forged"},
			HeaderDLQStream: {StreamDomain}, HeaderMsgID: {"wrong"}, HeaderReplay: {"3"},
			jetstream.ExpectedStreamHeader: {StreamTasks},
		}},
	}
	for _, m := range messages {
		// 通用发布接口不能伪造缺头消息。这里直接使用测试服务器模拟错误的生产者。
		_, err = pub.PublishMsg(ctx, m)
		require.ErrorIs(t, err, ErrInvalidEvent)
		_, err = conn.js.PublishMsg(ctx, m)
		require.NoError(t, err)
	}
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	letters := streamMsgs(t, conn.js, StreamDLQ)
	require.Len(t, letters, len(messages))
	for i, letter := range letters {
		seq := strconv.Itoa(i + 1)
		h := letter.Header
		assert.Equal(t, DLQSubject("svc", spec.Durable), letter.Subject)
		assert.Equal(t, messages[i].Data, letter.Data)
		assert.Equal(t, messages[i].Header[HeaderTenant], h[HeaderTenant])
		assert.Equal(t, messages[i].Header[HeaderType], h[HeaderType])
		assert.Equal(t, messages[i].Header[HeaderReplay], h[HeaderReplay])
		assert.NotContains(t, h, HeaderID)
		assert.NotContains(t, h, HeaderSource)
		assert.Equal(t, StreamDLQ, h.Get(jetstream.ExpectedStreamHeader))
		assert.Equal(t, "dlq-"+StreamTasks+"-"+seq+"-"+spec.Durable, h.Get(HeaderMsgID))
		assert.Equal(t, StreamTasks, h.Get(HeaderDLQStream))
		assert.Equal(t, spec.Durable, h.Get(HeaderDLQConsumer))
		assert.Equal(t, subject, h.Get(HeaderDLQSubject))
		assert.Equal(t, seq, h.Get(HeaderDLQSequence))
		assert.Equal(t, "1", h.Get(HeaderDLQDelivered))
		assert.Equal(t, DLQReasonPermanent, h.Get(HeaderDLQReason))
	}
}

func TestBrokenAdvisorySource(t *testing.T) {
	t.Parallel()
	checkAdvisorySource(t, newEnv(t))
}

func checkAdvisorySource(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	other := DLQStream(StreamOptions{})
	other.Name = "OTHER"
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), other))
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	_, err = c.ensure(ctx, StreamTasks)
	require.NoError(t, err)
	c.onAdvisory(&nats.Msg{Data: []byte(`{"stream":"TASKS","consumer":"svc-task-job","stream_seq":1,"deliveries":3}`)})
	assert.InDelta(t, 1, testutil.ToFloat64(conn.metrics.dlqUnconfirmed.WithLabelValues(spec.Service, "advisory_read")), 0)
	ack, err := conn.js.Publish(ctx, TaskSubject("svc", "job"), []byte("broken"))
	require.NoError(t, err)
	notify := func(consumer string) {
		adv, e := json.Marshal(maxDeliveriesAdvisory{
			Stream: StreamTasks, Consumer: consumer, StreamSeq: ack.Sequence, Deliveries: 3,
		})
		require.NoError(t, e)
		c.onAdvisory(&nats.Msg{Data: adv})
	}
	notify(spec.Durable)
	assert.Zero(t, streamCount(t, conn.js, other.Name), "同 subject 的其他流不能接收死信")
	require.NoError(t, conn.js.DeleteStream(ctx, other.Name))
	require.NoError(t, EnsureStreams(ctx, conn.js, DLQStream(StreamOptions{})))
	notify("another-consumer")
	assert.Zero(t, streamCount(t, conn.js, StreamDLQ), "其他 durable 的通告不能写入本消费者的死信")
	notify(spec.Durable)
	notify(spec.Durable)
	letters := streamMsgs(t, conn.js, StreamDLQ)
	require.Len(t, letters, 1)
	assert.Equal(t, DLQReasonAdvisory, letters[0].Header.Get(HeaderDLQReason))
	assert.NotContains(t, letters[0].Header, HeaderID)
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultDLQ), 0)
}

func TestBatchDisconnectBeforeRenewal(t *testing.T) {
	t.Parallel()
	checkDisconnectBeforeRenewal(t, newEnv(t))
}

func checkDisconnectBeforeRenewal(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
	first := newEnvAt(t, env.url)
	spec := batchSpec(func(_ context.Context, ds []*Delivery) []error {
		if ds[0].NumDelivered() == 1 {
			first.conn.nc.Close()
		}
		return []error{Permanent(errors.New("坏消息"))}
	})
	spec.MaxBatch = 1
	c, err := NewConsumer(first.conn, spec)
	require.NoError(t, err)
	durable, err := c.ensure(ctx, StreamTasks)
	require.NoError(t, err)
	_, err = NewPublisher(conn, PublisherOptions{Service: "svc"}).Publish(ctx, taskEvent("iot.svc.job.run.v1"))
	require.NoError(t, err)
	msg, err := durable.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	c.processBatch(ctx, newMsgQueue(1), []*queued{{msg: msg}})
	assert.InDelta(t, 1, handled(first, spec.Durable, ResultNak), 0)
	assert.Equal(t, uint64(1), streamCount(t, conn.js, StreamTasks))
	assert.Zero(t, streamCount(t, conn.js, StreamDLQ))

	// 首个连接无法续期、发布或告知服务端重投。另一消费者仍能在 AckWait 后收到原消息。
	backup, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, backup)
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	letters := streamMsgs(t, conn.js, StreamDLQ)
	require.Len(t, letters, 1)
	assert.Equal(t, "2", letters[0].Header.Get(HeaderDLQDelivered))
}

func TestBatchMissingDLQAck(t *testing.T) {
	t.Parallel()
	checkMissingDLQAck(t, newEnv(t))
}

func checkMissingDLQAck(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	dlq := DLQStream(StreamOptions{})
	dlq.NoAck = true
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), dlq))
	stream, err := conn.js.Stream(ctx, StreamDLQ)
	require.NoError(t, err)
	pub := NewPublisher(conn, PublisherOptions{Service: "svc"})
	const failures = 12
	const batch = failures + 2
	for range batch {
		_, err := pub.Publish(ctx, taskEvent("iot.svc.job.run.v1"))
		require.NoError(t, err)
	}
	spec := batchSpec(func(_ context.Context, ds []*Delivery) []error {
		results := make([]error, len(ds))
		for i, d := range ds {
			switch d.Sequence() {
			case batch:
				results[i] = ErrSkip
			case batch - 1:
				results[i] = nil
			default:
				results[i] = Permanent(errors.New("数据损坏"))
			}
		}
		return results
	})
	spec.MaxBatch, spec.BatchSize = batch, batch
	spec.MaxWait = time.Second
	spec.AckWait = 2 * time.Second
	spec.Retry = Backoff{Base: time.Second, Max: time.Second}
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	cancel, done, result := runConsumer(t, c)
	// 已经有消息写进死信流，但还没有回执。同批健康消息必须已完成，不等待死信超时。
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		info, e := stream.Info(ctx)
		require.NoError(check, e)
		assert.Positive(check, info.State.Msgs)
		assert.InDelta(check, 1, handled(env, spec.Durable, ResultAck), 0)
		assert.InDelta(check, 1, handled(env, spec.Durable, ResultSkipped), 0)
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case <-done:
		require.NoError(t, result())
	case <-time.After(2 * spec.AckWait):
		t.Fatal("整批退出时间不应随死信数量线性增加")
	}
	assert.InDelta(t, failures, handled(env, spec.Durable, ResultNak), 0)
	assert.InDelta(t, 0, handled(env, spec.Durable, ResultDLQ), 0)
	eventuallyStreamCount(t, conn.js, StreamTasks, failures)

	// 原投递只有收到写入确认后才能终止。重新启动消费后，已写入但丢失回执的死信仍只有一份。
	dlq.NoAck = false
	require.NoError(t, EnsureStreams(ctx, conn.js, dlq))
	c, err = NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	letters := streamMsgs(t, conn.js, StreamDLQ)
	require.Len(t, letters, failures)
	seen := make(map[string]bool)
	for _, letter := range letters {
		seen[letter.Header.Get(HeaderDLQSequence)] = true
	}
	for i := range failures {
		assert.True(t, seen[strconv.Itoa(i+1)])
	}
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultAck), 0)
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultSkipped), 0)
}
