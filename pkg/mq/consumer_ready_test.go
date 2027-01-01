package mq

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertNotReady(t *testing.T, c *Consumer) {
	t.Helper()
	select {
	case <-c.Ready():
		t.Fatal("所有分区就绪前错误地发出了通知")
	default:
	}
}

func TestConsumerReadyPartitions(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	opts := StreamOptions{}
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, EventsStream(0, opts), DLQStream(opts)))
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.Streams = EventsStreamNames(2)
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	ready := c.Ready()
	assertNotReady(t, c)
	c.Pause()
	stop := startConsumer(t, c)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(env.conn.metrics.ensureErrors.WithLabelValues(spec.Durable)) >= 1
	}, 5*time.Second, 5*time.Millisecond)
	_, err = env.conn.js.Consumer(t.Context(), spec.Streams[0], spec.Durable)
	require.NoError(t, err)
	assertNotReady(t, c)
	other := newEnvAt(t, env.url)
	pub := NewPublisher(other.conn, PublisherOptions{Service: "processor"})
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, EventsStream(1, opts)))
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("空流不应等待投递才通知就绪")
	}
	// 就绪后经另一条连接向每个分区发消息，验证全部分区都在消费。
	for i := range spec.Streams {
		_, err := pub.Publish(t.Context(), Event{
			Subject: EventSubject(i, EventTypeStatus, tenantA, productA), Tenant: tenantA,
			Type: "iot.device.status.changed.v1", Payload: payload("status"),
		})
		require.NoError(t, err)
	}
	c.Resume()
	require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 2 }, 5*time.Second, 5*time.Millisecond)
	stop()
	assert.Equal(t, ready, c.Ready())
}

func TestConsumerReadyCancellationAndRestart(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, c.Run(ctx))
	assertNotReady(t, c)
	require.ErrorIs(t, env.conn.SubscriptionBarrier()(ctx), context.Canceled)
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{})))
	for range 2 {
		stop := startConsumer(t, c)
		select {
		case <-c.Ready():
		case <-time.After(5 * time.Second):
			t.Fatal("未等到消费就绪")
		}
		require.Eventually(t, func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return len(c.queues) == 1
		}, 5*time.Second, 5*time.Millisecond)
		stop()
	}
}
