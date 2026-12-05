package mq

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	gapStream  = "GAPTEST"
	gapDurable = "svc-gap"
)

// gapSpec 返回消费 GAPTEST 的配置：handler 计数并确认，OnGap 由 onGap 决定结果。
func gapSpec(handled *atomic.Int32, onGap func(context.Context) error) ConsumerSpec {
	return ConsumerSpec{
		Service: "svc", Durable: gapDurable, Streams: []string{gapStream},
		AckWait: 2 * time.Second, MaxDeliver: 3, DisableAdvisory: true,
		Retry: Backoff{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond},
		Handler: func(context.Context, *Delivery) error {
			handled.Add(1)
			return nil
		},
		OnGap: onGap,
	}
}

// startConsumer 在后台运行消费者（确保退避缩短到毫秒级），返回停止函数（取消并等待 Run 返回 nil）。
func startConsumer(t *testing.T, c *Consumer) (stop func()) {
	t.Helper()
	c.ensureRetry = Backoff{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				assert.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Error("消费者未在 10s 内退出")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestConsumerOnGap(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	// 只保留最近 2 条消息的 Limits 流：消费者停止期间发布更多消息即可制造缺口。
	_, err := env.conn.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: gapStream, Subjects: []string{"gap.>"}, MaxMsgs: 2, Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)
	durableExists := func() bool {
		_, err := env.conn.js.Consumer(t.Context(), gapStream, gapDurable)
		return err == nil
	}
	ensureErrors := func() float64 {
		return testutil.ToFloat64(env.conn.metrics.ensureErrors.WithLabelValues(gapDurable))
	}
	publish := func(n int) {
		for range n {
			_, err := env.conn.js.Publish(t.Context(), "gap.x", []byte("x"))
			require.NoError(t, err)
		}
	}

	// 1. durable 不存在：回调失败时不创建 durable，退避重试；回调成功后才创建并开始拉取。
	var gaps, failures atomic.Int32
	failures.Store(2)
	var handled atomic.Int32
	c, err := NewConsumer(env.conn, gapSpec(&handled, func(context.Context) error {
		gaps.Add(1)
		if failures.Add(-1) >= 0 {
			return errors.New("纪元写入失败")
		}
		return nil
	}))
	require.NoError(t, err)
	stop := startConsumer(t, c)
	require.Eventually(t, func() bool { return gaps.Load() == 3 && durableExists() }, 5*time.Second, 5*time.Millisecond)
	assert.InDelta(t, 2, ensureErrors(), 0, "两次回调失败各计一次")
	publish(1)
	require.Eventually(t, func() bool { return handled.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		cons, err := env.conn.js.Consumer(t.Context(), gapStream, gapDurable)
		return err == nil && cons.CachedInfo().AckFloor.Stream == 1
	}, 5*time.Second, 5*time.Millisecond)
	stop()

	// 2. 已存在且没有缺口：不调用回调。
	c, err = NewConsumer(env.conn, gapSpec(&handled, func(context.Context) error {
		gaps.Add(1)
		return nil
	}))
	require.NoError(t, err)
	stop = startConsumer(t, c)
	publish(1)
	require.Eventually(t, func() bool { return handled.Load() == 2 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(3), gaps.Load(), "没有缺口时不调用")
	stop()

	// 3. 停止期间未消费的消息被流删除（AckFloor.Stream + 1 < FirstSeq）：回调后再开始拉取。
	publish(5)
	var gapSeen atomic.Int32
	c, err = NewConsumer(env.conn, gapSpec(&handled, func(context.Context) error {
		gaps.Add(1)
		gapSeen.Store(handled.Load())
		return nil
	}))
	require.NoError(t, err)
	startConsumer(t, c)
	require.Eventually(t, func() bool { return handled.Load() == 4 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(4), gaps.Load(), "有缺口时调用一次")
	assert.Equal(t, int32(2), gapSeen.Load(), "回调先于拉取执行")
}

func TestConsumerEnsureCanceledDuringBackoff(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	var gaps atomic.Int32
	spec := gapSpec(new(atomic.Int32), func(context.Context) error {
		gaps.Add(1)
		return errors.New("一直失败")
	})
	_, err := env.conn.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: gapStream, Subjects: []string{"gap.>"}, Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	require.Eventually(t, func() bool { return gaps.Load() >= 2 }, 5*time.Second, 5*time.Millisecond)
	stop() // 断言 Run 返回 nil
	_, err = env.conn.js.Consumer(t.Context(), gapStream, gapDurable)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound, "回调一直失败时不创建 durable")
}

func TestConsumerOnGapDeliverNewKeepsCallbackMessages(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.conn.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: gapStream, Subjects: []string{"gap.>"}, Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)
	_, err = env.conn.js.Publish(t.Context(), "gap.x", []byte("before")) // seq 1：DeliverNew 不投递
	require.NoError(t, err)

	var (
		mu   sync.Mutex
		seqs []uint64
		gaps atomic.Int32
	)
	delivered := func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seqs)
	}
	newSpec := func(onGap func(context.Context) error) ConsumerSpec {
		spec := gapSpec(new(atomic.Int32), onGap)
		spec.DeliverPolicy = jetstream.DeliverNewPolicy
		spec.Handler = func(_ context.Context, d *Delivery) error {
			mu.Lock()
			defer mu.Unlock()
			seqs = append(seqs, d.Sequence())
			return nil
		}
		return spec
	}
	durableConfig := func() jetstream.ConsumerConfig {
		cons, err := env.conn.js.Consumer(t.Context(), gapStream, gapDurable)
		require.NoError(t, err)
		return cons.CachedInfo().Config
	}

	// (a) 回调执行期间发布的消息（seq 2）不因 DeliverNew 丢失。
	c, err := NewConsumer(env.conn, newSpec(func(ctx context.Context) error {
		gaps.Add(1)
		_, err := env.conn.js.Publish(ctx, "gap.x", []byte("during"))
		return err
	}))
	require.NoError(t, err)
	stop := startConsumer(t, c)
	require.Eventually(t, func() bool { return len(delivered()) == 1 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, []uint64{2}, delivered(), "回调之前已有的消息不投递，回调期间的消息投递")
	cfg := durableConfig()
	assert.Equal(t, jetstream.DeliverByStartSequencePolicy, cfg.DeliverPolicy)
	assert.Equal(t, uint64(2), cfg.OptStartSeq, "起点为回调之前记录的 LastSeq + 1")

	// (b) 再次确保（同一 Consumer 与重启后的新 Consumer）沿用已存在 durable 的投递起点。
	_, err = c.ensure(t.Context(), gapStream)
	require.NoError(t, err)
	stop()
	c, err = NewConsumer(env.conn, newSpec(func(context.Context) error {
		gaps.Add(1)
		return nil
	}))
	require.NoError(t, err)
	startConsumer(t, c)
	_, err = env.conn.js.Publish(t.Context(), "gap.x", []byte("after"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(delivered()) == 2 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, []uint64{2, 3}, delivered())
	assert.Equal(t, int32(1), gaps.Load(), "durable 已存在且没有缺口，不再回调")
	cfg = durableConfig()
	assert.Equal(t, jetstream.DeliverByStartSequencePolicy, cfg.DeliverPolicy)
	assert.Equal(t, uint64(2), cfg.OptStartSeq)
}
