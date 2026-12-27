package mq

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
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
	// 就绪后经另一条连接向每个分区发通告，验证全部订阅都已到达服务端。
	for i, stream := range spec.Streams {
		ack, err := pub.Publish(t.Context(), Event{
			Subject: EventSubject(i, EventTypeStatus, tenantA, productA), Tenant: tenantA,
			Type: "iot.device.status.changed.v1", Payload: payload("status"),
		})
		require.NoError(t, err)
		adv, err := json.Marshal(maxDeliveriesAdvisory{
			Stream: stream, Consumer: spec.Durable, StreamSeq: ack.Sequence, Deliveries: 1,
		})
		require.NoError(t, err)
		subject := "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + stream + "." + spec.Durable
		require.NoError(t, other.conn.nc.Publish(subject, adv))
	}
	eventuallyStreamCount(t, env.conn.js, StreamDLQ, 2)
	stop()
	assert.Equal(t, ready, c.Ready())
}

func TestConsumerReadyCancellationAndRestart(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.DisableAdvisory = true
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

func TestConsumerReadyDeniedAdvisory(t *testing.T) {
	t.Parallel()
	sub := "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.EVENTS_1.>"
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true, NoLog: true,
		NoAuthUser: "consumer",
		Users: []*server.User{{Username: "consumer", Permissions: &server.Permissions{
			Subscribe: &server.SubjectPermission{Deny: []string{sub}},
		}}},
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	require.True(t, srv.ReadyForConnections(5*time.Second))
	env := newEnvAt(t, srv.ClientURL())
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, EventsStream(0, StreamOptions{}), EventsStream(1, StreamOptions{})))
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.Streams = EventsStreamNames(2)
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorIs(t, c.Run(ctx), nats.ErrPermissionViolation)
	assertNotReady(t, c)
}
