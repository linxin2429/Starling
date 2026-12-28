package mq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// publishTasks 首条带重放头，其他消息正常发布。
func publishTasks(t *testing.T, conn *Conn, n int) {
	t.Helper()
	pub := NewPublisher(conn, PublisherOptions{Service: "svc"})
	for i := range n {
		ev := taskEvent("iot.svc.job.run.v1")
		if i == 0 {
			ev.Header = nats.Header{HeaderReplay: {"1"}}
		}
		_, err := pub.Publish(t.Context(), ev)
		require.NoError(t, err)
	}
}

// awaitQueued 在 Pause 已生效且原批次的 Hold 消息已回到队列后才允许下一次 Resume。
func awaitQueued(t *testing.T, c *Consumer, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for q := range c.queues {
			return c.paused && len(q.waiting()) == n
		}
		return false
	}, 5*time.Second, 5*time.Millisecond)
}

func TestConsumerPause(t *testing.T) {
	t.Parallel()
	checkConsumerPause(t, newEnv(t))
}

func checkConsumerPause(t *testing.T, env *testEnv) {
	t.Helper()
	const repeats = 10
	ctx := t.Context()
	conn := env.conn
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{})))
	publishTasks(t, conn, 4)
	var c *Consumer
	var calls atomic.Int32
	var completed []uint64
	spec := batchSpec(func(_ context.Context, ds []*Delivery) []error {
		for _, d := range ds {
			assert.Equal(t, uint64(1), d.NumDelivered())
		}
		if calls.Add(1) <= repeats {
			c.Pause()
			c.Pause()
			assert.Len(t, ds, 2)
			for i, d := range ds {
				assert.Equal(t, uint64(i+1), d.Sequence())
			}
			return []error{Hold(errors.New("依赖故障")), Hold(errors.New("依赖故障"))}
		}
		for _, d := range ds {
			completed = append(completed, d.Sequence())
		}
		return make([]error, len(ds))
	})
	spec.AckWait = 800 * time.Millisecond
	spec.BatchSize = 4
	spec.MaxBatch = 2
	var err error
	c, err = NewConsumer(conn, spec)
	require.NoError(t, err)
	assert.Equal(t, 1, testutil.CollectAndCount(conn.metrics.replayed))
	assert.Equal(t, 1, testutil.CollectAndCount(conn.metrics.paused))
	paused := conn.metrics.paused.WithLabelValues(spec.Durable)
	replayed := conn.metrics.replayed.WithLabelValues(spec.Durable)
	assert.Zero(t, testutil.ToFloat64(paused))
	assert.Zero(t, testutil.ToFloat64(replayed))
	c.Pause()
	stop := startConsumer(t, c)
	awaitQueued(t, c, 0)
	other, err := conn.js.Consumer(ctx, StreamTasks, spec.Durable)
	require.NoError(t, err)
	assert.Equal(t, uint64(4), other.CachedInfo().NumPending)
	assert.Zero(t, other.CachedInfo().NumWaiting, "启动前暂停不发拉取")
	for i := range repeats {
		c.Resume()
		awaitQueued(t, c, 4)
		assert.Equal(t, int32(i+1), calls.Load())
		assert.InDelta(t, 1, testutil.ToFloat64(paused), 0)
		assert.InDelta(t, 1, testutil.ToFloat64(replayed), 0, "Hold 不重复计入重放")
		if i == 0 {
			// 同一个 durable 的另一个拉取者跨三个 AckWait 都拿不到保留的 2 条和已拉取未处理的 2 条。
			_, err := other.Next(jetstream.FetchMaxWait(3 * spec.AckWait))
			require.ErrorIs(t, err, nats.ErrTimeout)
			publishTasks(t, conn, 2)
		}
	}
	info, err := other.Info(ctx)
	require.NoError(t, err)
	assert.Equal(t, 4, info.NumAckPending)
	assert.Equal(t, uint64(2), info.NumPending, "暂停期间不继续拉取")
	c.Resume()
	c.Resume()
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	assert.Equal(t, []uint64{1, 2, 3, 4, 5, 6}, completed)
	assert.Zero(t, testutil.ToFloat64(paused))
	assert.InDelta(t, 2, testutil.ToFloat64(replayed), 0)
	assert.Zero(t, handled(env, spec.Durable, ResultNak))
}

func TestConsumerHold(t *testing.T) {
	t.Parallel()
	assert.NoError(t, Hold(nil))
	cause := errors.New("整体依赖故障")
	wrapped := fmt.Errorf("批次失败: %w", Hold(Permanent(cause)))
	require.ErrorIs(t, wrapped, cause)
	assert.Contains(t, wrapped.Error(), cause.Error())
	env := newEnv(t)
	conn := env.conn
	require.NoError(t, EnsureStreams(t.Context(), conn.js, TasksStream(StreamOptions{})))
	var c *Consumer
	var attempts []uint64
	spec := baseSpec(func(_ context.Context, d *Delivery) error {
		attempts = append(attempts, d.NumDelivered())
		switch len(attempts) {
		case 1:
			return wrapped // 未暂停，退避后重投
		case 2:
			c.Pause()
			return wrapped
		default:
			return nil
		}
	})
	var err error
	c, err = NewConsumer(conn, spec)
	require.NoError(t, err)
	publishTasks(t, conn, 1)
	stop := startConsumer(t, c)
	awaitQueued(t, c, 1)
	c.Resume()
	eventuallyStreamCount(t, conn.js, StreamTasks, 0)
	stop()
	assert.Equal(t, []uint64{1, 2, 2}, attempts)
	assert.InDelta(t, 1, handled(env, spec.Durable, ResultNak), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(conn.metrics.replayed.WithLabelValues(spec.Durable)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(conn.metrics.redelivered.WithLabelValues(spec.Durable)), 0)
}

func TestConsumerPauseExit(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	conn := env.conn
	ctx := t.Context()
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{})))
	spec := baseSpec(func(context.Context, *Delivery) error { t.Error("暂停时不应开始处理"); return nil })
	spec.AckWait = time.Second
	spec.BatchSize = 3
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	require.Eventually(t, func() bool {
		cons, err := conn.js.Consumer(ctx, StreamTasks, spec.Durable)
		return err == nil && cons.CachedInfo().NumWaiting == 1
	}, 5*time.Second, 10*time.Millisecond)
	c.Pause()
	publishTasks(t, conn, 4)
	awaitQueued(t, c, 3)
	stop()
	assert.Zero(t, handled(env, spec.Durable, ResultNak), "暂停退出时不主动 Nak")
	other, err := conn.js.Consumer(ctx, StreamTasks, spec.Durable)
	require.NoError(t, err)
	assert.Equal(t, 3, other.CachedInfo().NumAckPending)
	assert.Equal(t, uint64(1), other.CachedInfo().NumPending, "只接收暂停前已经发起的拉取")
	got := map[uint64]uint64{}
	for range 4 {
		msg, err := other.Next(jetstream.FetchMaxWait(3 * time.Second))
		require.NoError(t, err)
		meta, err := msg.Metadata()
		require.NoError(t, err)
		got[meta.Sequence.Stream] = meta.NumDelivered
		require.NoError(t, msg.DoubleAck(ctx))
	}
	assert.Equal(t, map[uint64]uint64{1: 2, 2: 2, 3: 2, 4: 1}, got)
}

func TestConsumerConcurrentPauseResume(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	c, err := NewConsumer(env.conn, baseSpec(func(context.Context, *Delivery) error { return nil }))
	require.NoError(t, err)
	for range 3 {
		c.queues[newMsgQueue(1)] = struct{}{}
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(c.Pause)
		wg.Go(c.Resume)
	}
	wg.Wait()
	c.Pause()
	for q := range c.queues {
		assert.True(t, q.paused)
	}
	c.Resume()
	for q := range c.queues {
		assert.False(t, q.paused)
	}
}

func TestConsumerPausedDeletion(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	conn := env.conn
	require.NoError(t, EnsureStreams(t.Context(), conn.js, TasksStream(StreamOptions{})))
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.MetricsInterval = 20 * time.Millisecond
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	c.Pause()
	_, done, result := runConsumer(t, c)
	awaitQueued(t, c, 0)
	require.NoError(t, conn.js.DeleteConsumer(t.Context(), StreamTasks, spec.Durable))
	select {
	case <-done:
		require.ErrorIs(t, result(), jetstream.ErrConsumerNotFound)
	case <-time.After(5 * time.Second):
		t.Fatal("暂停时也需要感知 durable 已删除")
	}
}

// 同名 durable 的一个实例可以只负责一部分流。暂停不得掩盖其他流上的真实积压。
func TestConsumerPauseScopedToStreams(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.Streams = []string{"EVENTS_0", "EVENTS_1"}
	first, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	spec.Streams = []string{"EVENTS_2"}
	second, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	v := env.conn.metrics.streamPaused
	require.Equal(t, 3, testutil.CollectAndCount(v))
	paused := func(name string) float64 {
		return testutil.ToFloat64(v.WithLabelValues(name, spec.Durable))
	}
	for _, tc := range []struct {
		change func()
		a, b   float64
	}{
		{first.Pause, 1, 0},
		{second.Pause, 1, 1},
		{first.Resume, 0, 1},
		{second.Resume, 0, 0},
	} {
		tc.change()
		assert.Equal(t, tc.a, paused("EVENTS_0"))
		assert.Equal(t, tc.a, paused("EVENTS_1"))
		assert.Equal(t, tc.b, paused("EVENTS_2"))
	}
}
