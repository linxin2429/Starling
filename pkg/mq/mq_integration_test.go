//go:build integration

package mq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/mq/inbox"
	"github.com/dengxinlin/iot-platform/pkg/testutil/mqtest"
)

// TestIntegrationMessaging 在真实的 nats:2.15.2（-js）与 valkey:8.1.11 上验证消息去重、追踪传播、错误语义与 DLQ。
func TestIntegrationMessaging(t *testing.T) {
	natsURL := mqtest.StartNATS(t)
	valkeyURL := mqtest.StartValkey(t)

	t.Run("去重", func(t *testing.T) {
		env := newEnvAt(t, natsURL)
		require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
		t.Cleanup(func() { deleteStreams(env, StreamTasks, StreamDLQ) })
		opts, err := redis.ParseURL(valkeyURL)
		require.NoError(t, err)
		rdb := redis.NewClient(opts)
		t.Cleanup(func() { _ = rdb.Close() })

		var mu sync.Mutex
		calls := map[string]int{}
		spec := baseSpec(func(_ context.Context, d *Delivery) error {
			mu.Lock()
			defer mu.Unlock()
			calls[d.ID()]++
			return nil
		})
		spec.Dedup = inbox.NewValkey(rdb, "iot:ib:it:")
		c, err := NewConsumer(env.conn, spec)
		require.NoError(t, err)
		runConsumer(t, c)
		pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})

		// 1) JetStream 去重窗口：同一 Nats-Msg-Id 只写入一次。
		ev := taskEvent("iot.svc.job.ok.v1")
		ev.ID = uuid.Must(uuid.NewV7())
		a1, err := pub.Publish(t.Context(), ev)
		require.NoError(t, err)
		a2, err := pub.Publish(t.Context(), ev)
		require.NoError(t, err)
		assert.False(t, a1.Duplicate)
		assert.True(t, a2.Duplicate)

		// 2) 去重窗口之外的重复（不同 Nats-Msg-Id、相同 mid）：由 Valkey inbox 去重。
		replay := ev
		replay.MsgID = ev.ID.String() + "-r1"
		replay.Header = map[string][]string{HeaderReplay: {"1"}}
		_, err = pub.Publish(t.Context(), replay)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			return handled(env, spec.Durable, ResultAck) == 1 && handled(env, spec.Durable, ResultSkipped) == 1
		}, 10*time.Second, 20*time.Millisecond)
		mu.Lock()
		assert.Equal(t, 1, calls[ev.ID.String()], "同一 mid 只处理一次")
		mu.Unlock()
		ttl, err := rdb.TTL(t.Context(), "iot:ib:it:"+spec.Durable+":"+ev.ID.String()).Result()
		require.NoError(t, err)
		assert.Greater(t, ttl, time.Hour, "处理成功后按 DedupTTL 保留")
	})

	t.Run("追踪传播", func(t *testing.T) {
		env := newEnvAt(t, natsURL)
		require.NoError(t, EnsureStreams(t.Context(), env.conn.js, EventsStream(0, StreamOptions{}), EventsStream(1, StreamOptions{})))
		t.Cleanup(func() { deleteStreams(env, "EVENTS_0", "EVENTS_1") })
		got := make(chan trace.SpanContext, 2)
		c, err := NewConsumer(env.conn, ConsumerSpec{
			Service: "data", Durable: "data-writer-latest", Streams: EventsStreamNames(2),
			FilterSubjects: []string{EventTypeFilter(EventTypeProp)},
			Handler: func(ctx context.Context, _ *Delivery) error {
				got <- trace.SpanContextFromContext(ctx)
				return nil
			},
		})
		require.NoError(t, err)
		runConsumer(t, c)

		ctx, parent := env.tp.Tracer("it").Start(t.Context(), "connector-uplink")
		dev := uuid.Must(uuid.NewV7())
		_, err = NewPublisher(env.conn, PublisherOptions{Service: "processor"}).Publish(ctx, Event{
			Subject: EventSubject(Partition(dev, 2), EventTypeProp, tenantA, productA),
			Type:    "iot.device.property.reported.v1", Tenant: tenantA, Payload: payload("t=21"),
		})
		parent.End()
		require.NoError(t, err)
		select {
		case sc := <-got:
			assert.Equal(t, parent.SpanContext().TraceID(), sc.TraceID())
		case <-time.After(10 * time.Second):
			t.Fatal("未收到消息")
		}
	})

	t.Run("错误语义与 DLQ", func(t *testing.T) {
		env := newEnvAt(t, natsURL)
		require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
		t.Cleanup(func() { deleteStreams(env, StreamTasks, StreamDLQ) })
		cnt := newCounter()
		spec := baseSpec(Route(map[string]Handler{
			"iot.svc.job.ok.v1": func(context.Context, *Delivery) error { cnt.inc("ok"); return nil },
			"iot.svc.job.retry.v1": func(context.Context, *Delivery) error {
				if cnt.inc("retry") < 2 {
					return Retry(errors.New("限流"), 50*time.Millisecond)
				}
				return nil
			},
			"iot.svc.job.perm.v1": func(context.Context, *Delivery) error {
				cnt.inc("perm")
				return Permanent(errorx.InvalidArgument("BAD_PAYLOAD", "坏消息"))
			},
			"iot.svc.job.fail.v1": func(context.Context, *Delivery) error {
				cnt.inc("fail")
				return errors.New("下游不可用")
			},
		}))
		c, err := NewConsumer(env.conn, spec)
		require.NoError(t, err)
		runConsumer(t, c)
		pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
		for _, typ := range []string{"ok", "unknown", "retry", "perm", "fail"} {
			_, err := pub.Publish(t.Context(), taskEvent("iot.svc.job."+typ+".v1"))
			require.NoError(t, err)
		}
		require.Eventually(t, func() bool {
			return handled(env, spec.Durable, ResultAck) == 2 && handled(env, spec.Durable, ResultSkipped) == 1 &&
				handled(env, spec.Durable, ResultDLQ) == 2
		}, 15*time.Second, 20*time.Millisecond)
		assert.Equal(t, 2, cnt.get("retry"))
		assert.Equal(t, 1, cnt.get("perm"))
		assert.Equal(t, spec.MaxDeliver, cnt.get("fail"))

		dlq := streamMsgs(t, env.conn.js, StreamDLQ)
		require.Len(t, dlq, 2)
		reasons := map[string]string{}
		for _, m := range dlq {
			reasons[m.Header.Get(HeaderType)] = m.Header.Get(HeaderDLQReason)
			assert.Equal(t, TaskSubject("svc", "job"), m.Header.Get(HeaderDLQSubject))
			assert.NotEmpty(t, m.Header.Get(HeaderID))
		}
		assert.Equal(t, "permanent:BAD_PAYLOAD", reasons["iot.svc.job.perm.v1"])
		assert.Equal(t, DLQReasonMaxDeliver, reasons["iot.svc.job.fail.v1"])
		eventuallyStreamCount(t, env.conn.js, StreamTasks, 0)
	})

	t.Run("排队超过 AckWait 不重投且 inbox 租约不丢消息", func(t *testing.T) {
		env := newEnvAt(t, natsURL)
		require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{}), DLQStream(StreamOptions{})))
		t.Cleanup(func() { deleteStreams(env, StreamTasks, StreamDLQ) })
		opts, err := redis.ParseURL(valkeyURL)
		require.NoError(t, err)
		rdb := redis.NewClient(opts)
		t.Cleanup(func() { _ = rdb.Close() })
		cnt := newCounter()
		spec := baseSpec(func(ctx context.Context, d *Delivery) error {
			if cnt.inc(d.ID()) == 1 && d.Type() == "iot.svc.job.flaky.v1" {
				return errors.New("首次失败")
			}
			select { // 模拟每条 300ms 的处理耗时：12 条排队合计约 3.6s，远超 AckWait
			case <-time.After(300 * time.Millisecond):
			case <-ctx.Done():
			}
			return nil
		})
		spec.Durable = "svc-task-slow"
		spec.AckWait = time.Second
		spec.HandlerTimeout = 500 * time.Millisecond
		spec.BatchSize = 16
		spec.MaxDeliver = 2
		spec.Dedup = inbox.NewValkey(rdb, "iot:ib:it2:")
		c, err := NewConsumer(env.conn, spec)
		require.NoError(t, err)
		runConsumer(t, c)
		pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
		for range 11 {
			_, err := pub.Publish(t.Context(), taskEvent("iot.svc.job.ok.v1"))
			require.NoError(t, err)
		}
		_, err = pub.Publish(t.Context(), taskEvent("iot.svc.job.flaky.v1"))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return handled(env, spec.Durable, ResultAck) == 12 }, 20*time.Second, 20*time.Millisecond)
		assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.redelivered.WithLabelValues(spec.Durable)), 0,
			"只有首次失败的消息重投一次")
		assert.Zero(t, handled(env, spec.Durable, ResultSkipped), "失败后释放租约，重投时不会被当作重复")
		assert.Equal(t, uint64(0), streamCount(t, env.conn.js, StreamDLQ), "慢但成功的消息不会进入 DLQ")
	})

	t.Run("标准 stream 幂等创建与校验", func(t *testing.T) {
		env := newEnvAt(t, natsURL)
		cfgs := StandardStreams(2, StreamOptions{MaxBytes: 64 << 20})
		require.NoError(t, EnsureStreams(t.Context(), env.conn.js, cfgs...))
		require.NoError(t, EnsureStreams(t.Context(), env.conn.js, cfgs...))
		require.NoError(t, VerifyStreams(t.Context(), env.conn.js, cfgs...))
		names := make([]string, 0, len(cfgs))
		for _, c := range cfgs {
			names = append(names, c.Name)
		}
		deleteStreams(env, names...)
	})
}

func deleteStreams(env *testEnv, names ...string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, n := range names {
		_ = env.conn.js.DeleteStream(ctx, n) // 测试清理：stream 不存在时忽略
	}
}
