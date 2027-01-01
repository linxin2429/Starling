package mq

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConsumerExhaustedDLQ(t *testing.T) {
	t.Parallel()
	checkExhaustedDLQ(t, newEnv(t))
}

// checkExhaustedDLQ 让死信流拒收，直到处理次数用完之后又失败多次，再恢复死信流。原消息必须一直保留，
// 恢复后自动进入死信，期间不能多调用一次 handler。服务端限制次数时，用完之后不会再投递，死信流恢复后仍为空。
func checkExhaustedDLQ(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	dlq := DLQStream(StreamOptions{})
	dlq.MaxMsgSize = 1
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), dlq))
	var calls atomic.Int32
	spec := baseSpec(func(context.Context, *Delivery) error {
		calls.Add(1)
		return errors.New("处理失败")
	})
	spec.MaxDeliver = 2
	var dead deadLetters
	spec.OnDeadLetter = dead.record
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	defer stop()
	ack, err := NewPublisher(conn, PublisherOptions{Service: "svc"}).Publish(ctx, taskEvent("iot.svc.job.fail.v1"))
	require.NoError(t, err)
	failed := conn.metrics.dlqUnconfirmed.WithLabelValues(spec.Service)
	require.Eventually(t, func() bool { return testutil.ToFloat64(failed) >= 4 }, 10*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(2), calls.Load())
	assert.Equal(t, uint64(1), streamCount(t, conn.js, StreamTasks), "死信未写入前原消息必须保留")
	assert.Zero(t, streamCount(t, conn.js, StreamDLQ))
	assert.Empty(t, dead.counts())

	require.NoError(t, EnsureStreams(ctx, conn.js, DLQStream(StreamOptions{})))
	eventuallyStreamCount(t, conn.js, StreamDLQ, 1)
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	letter := streamMsgs(t, conn.js, StreamDLQ)[0].Header
	assert.Equal(t, strconv.FormatUint(ack.Sequence, 10), letter.Get(HeaderDLQSequence))
	assert.Equal(t, DLQReasonMaxDeliver, letter.Get(HeaderDLQReason))
	assert.Equal(t, int32(2), calls.Load(), "补做死信时不能再调用 handler")
	assert.Equal(t, map[string]int{DLQReasonMaxDeliver: 1}, dead.counts())
}

// 不理会 ctx 的 handler 超过 AckWait 后，服务端重新投递。此时处理次数已用完，由另一个协程补做死信，
// 原协程返回后再次写入会命中去重窗口。
func TestConsumerSpentAfterAckWait(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	release := make(chan struct{})
	var calls atomic.Int32
	spec := baseSpec(func(context.Context, *Delivery) error {
		calls.Add(1)
		<-release
		return errors.New("处理超时")
	})
	spec.AckWait, spec.HandlerTimeout = 500*time.Millisecond, 100*time.Millisecond
	spec.MaxDeliver, spec.Concurrency = 1, 2
	var dead deadLetters
	spec.OnDeadLetter = dead.record
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	runConsumer(t, c)
	_, err = NewPublisher(env.conn, PublisherOptions{Service: "svc"}).Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
	require.NoError(t, err)
	eventuallyStreamCount(t, env.conn.js, StreamDLQ, 1)
	letter := streamMsgs(t, env.conn.js, StreamDLQ)[0].Header
	assert.Equal(t, DLQReasonMaxDeliver, letter.Get(HeaderDLQReason))
	assert.Equal(t, "2", letter.Get(HeaderDLQDelivered))
	close(release)
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultTerm) == 1 }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), calls.Load())
	assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDLQ))
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultDLQ), 0, "去重命中时不重复计数")
	assert.Equal(t, map[string]int{DLQReasonMaxDeliver: 2}, dead.counts())
}

func TestConsumerSpentAfterExit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name           string
		batch, disable bool
	}{
		{"逐条", false, false},
		{"批量", true, false},
		{"未启用死信", false, true},
		{"批量且未启用死信", true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			checkSpentAfterExit(t, newEnv(t), tt.batch, tt.disable)
		})
	}
}

// checkSpentAfterExit 模拟每次处理都使进程退出的消息：连接断开，既没有确认也没有死信。
// 处理次数用完后由接替的实例补做死信，不再调用 handler。同批的健康消息照常处理。
func checkSpentAfterExit(t *testing.T, env *testEnv, batch, disable bool) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
	pub := NewPublisher(conn, PublisherOptions{Service: "svc"})
	poison, err := pub.Publish(ctx, taskEvent("iot.svc.job.run.v1"))
	require.NoError(t, err)
	var calls, healthy atomic.Int32
	build := func(e *testEnv, exit bool) *Consumer {
		one := func(d *Delivery) error {
			if d.Sequence() != poison.Sequence {
				healthy.Add(1)
				return nil
			}
			calls.Add(1)
			if exit {
				e.conn.nc.Close()
			}
			return nil
		}
		spec := baseSpec(func(_ context.Context, d *Delivery) error { return one(d) })
		if batch {
			spec = batchSpec(func(_ context.Context, ds []*Delivery) []error {
				results := make([]error, len(ds))
				for i, d := range ds {
					results[i] = one(d)
				}
				return results
			})
		}
		spec.AckWait, spec.MaxDeliver, spec.DisableDLQ = 500*time.Millisecond, 2, disable
		c, e2 := NewConsumer(e.conn, spec)
		require.NoError(t, e2)
		return c
	}
	for range 2 {
		c := build(newEnvAt(t, env.url), true)
		durable, e := c.ensure(ctx, StreamTasks)
		require.NoError(t, e)
		require.Equal(t, ServerMaxDeliver, durable.CachedInfo().Config.MaxDeliver, "建立时就不能带上限")
		msg, e := durable.Next(jetstream.FetchMaxWait(5 * time.Second))
		require.NoError(t, e)
		if batch {
			c.processBatch(ctx, newMsgQueue(1), []*queued{{msg: msg}})
		} else {
			c.process(ctx, newMsgQueue(1), &queued{msg: msg})
		}
	}
	_, err = pub.Publish(ctx, taskEvent("iot.svc.job.run.v1"))
	require.NoError(t, err)
	stop := startConsumer(t, build(env, false))
	defer stop()
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	assert.Equal(t, int32(2), calls.Load(), "处理次数用完后不能再调用 handler")
	assert.Equal(t, int32(1), healthy.Load())
	letters := streamMsgs(t, conn.js, StreamDLQ)
	if disable {
		assert.Empty(t, letters)
		return
	}
	require.Len(t, letters, 1)
	assert.Equal(t, strconv.FormatUint(poison.Sequence, 10), letters[0].Header.Get(HeaderDLQSequence))
	assert.Equal(t, DLQReasonMaxDeliver, letters[0].Header.Get(HeaderDLQReason))
	assert.Equal(t, "3", letters[0].Header.Get(HeaderDLQDelivered))
}

func TestConsumerLiftsServerLimit(t *testing.T) {
	t.Parallel()
	checkLiftServerLimit(t, newEnv(t))
}

// checkLiftServerLimit 核对已有的限次 durable 在启动时原地改为不限次。最后一次投递仍在途的消息也能再次收到。
func checkLiftServerLimit(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
	spec := baseSpec(func(context.Context, *Delivery) error { return errors.New("不应调用") })
	spec.AckWait, spec.MaxDeliver = time.Second, 1
	old, err := conn.js.CreateConsumer(ctx, StreamTasks, jetstream.ConsumerConfig{
		Durable: spec.Durable, AckPolicy: jetstream.AckExplicitPolicy, AckWait: spec.AckWait, MaxDeliver: 1,
		MaxAckPending: DefaultMaxAckPending,
	})
	require.NoError(t, err)
	_, err = NewPublisher(conn, PublisherOptions{Service: "svc"}).Publish(ctx, taskEvent("iot.svc.job.run.v1"))
	require.NoError(t, err)
	_, err = old.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	defer stop()
	eventuallyStreamCount(t, conn.js, StreamDLQ, 1)
	info, err := old.Info(ctx)
	require.NoError(t, err)
	assert.Equal(t, ServerMaxDeliver, info.Config.MaxDeliver)
	assert.Equal(t, old.CachedInfo().Created, info.Created, "原地更新，不重建 durable")
}

// 旧版副本在新版运行期间重启，会把上限写回。下个指标周期须重新取消，投递位置不变。
func TestConsumerRestoresServerLimit(t *testing.T) {
	t.Parallel()
	ctx, env := t.Context(), newEnv(t)
	env.ensureStandard(t)
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.MetricsInterval = 20 * time.Millisecond
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	defer stop()
	<-c.Ready()
	durable, err := env.conn.js.Consumer(ctx, StreamTasks, spec.Durable)
	require.NoError(t, err)
	before := durable.CachedInfo()
	cfg := before.Config
	cfg.MaxDeliver = spec.MaxDeliver
	_, err = env.conn.js.UpdateConsumer(ctx, StreamTasks, cfg)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		info, err := durable.Info(ctx)
		require.NoError(ct, err)
		assert.Equal(ct, before.Config, info.Config)
		assert.Equal(ct, before.Created, info.Created)
	}, 5*time.Second, 10*time.Millisecond)
}

// 用完次数的消息排在健康消息前面并处于同一批。健康消息照常处理或保留，两者不能互相替换。
func TestBatchSpentWithHealthy(t *testing.T) {
	t.Parallel()
	for _, hold := range []bool{false, true} {
		t.Run(map[bool]string{false: "健康消息成功", true: "健康消息保留"}[hold], func(t *testing.T) {
			t.Parallel()
			checkSpentWithHealthy(t, newEnv(t), hold)
		})
	}
}

func checkSpentWithHealthy(t *testing.T, env *testEnv, hold bool) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	env.ensureStandard(t)
	var handledSeqs []uint64
	spec := batchSpec(func(_ context.Context, ds []*Delivery) []error {
		results := make([]error, len(ds))
		for i, d := range ds {
			handledSeqs = append(handledSeqs, d.Sequence())
			if hold {
				results[i] = Hold(errors.New("依赖故障"))
			}
		}
		return results
	})
	spec.MaxDeliver = 1
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	durable, err := c.ensure(ctx, StreamTasks)
	require.NoError(t, err)
	next := func() *queued {
		msg, err := durable.Next(jetstream.FetchMaxWait(5 * time.Second))
		require.NoError(t, err)
		return &queued{msg: msg}
	}
	publishTasks(t, conn, 1)
	require.NoError(t, next().msg.Nak())
	spent := next()
	publishTasks(t, conn, 1)
	healthy := next()
	q := newMsgQueue(1)
	q.setPaused(hold)
	c.processBatch(ctx, q, []*queued{spent, healthy})

	assert.Equal(t, []uint64{2}, handledSeqs, "用完次数的消息不能进入 handler")
	letters := streamMsgs(t, conn.js, StreamDLQ)
	require.Len(t, letters, 1)
	assert.Equal(t, "1", letters[0].Header.Get(HeaderDLQSequence))
	if hold {
		assert.Equal(t, []jetstream.Msg{healthy.msg}, q.waiting())
		eventuallyStreamCount(t, conn.js, StreamTasks, 1, "只能终止用完次数的消息")
		return
	}
	assert.Empty(t, q.waiting())
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
}
