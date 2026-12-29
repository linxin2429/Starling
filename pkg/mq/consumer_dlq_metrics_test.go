package mq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDLQUnconfirmedCardinality(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	conn := &Conn{metrics: NewMetrics(nil), logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	spec := baseSpec(func(context.Context, *Delivery) error { return nil })
	spec.Service, spec.Streams = "data", EventsStreamNames(1024)
	spec.Durable = "data-writer-tdengine"
	first, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	spec.Durable = "data-writer-usage"
	last, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	failed := conn.metrics.dlqUnconfirmed
	assert.Equal(t, 3, testutil.CollectAndCount(failed))
	first.unconfirmedDLQ(t.Context(), spec.Streams[0], 19, 3, dlqStageDelivery, errors.New("转存失败"))
	last.unconfirmedDLQ(t.Context(), spec.Streams[1023], 27, 3, dlqStageDelivery, errors.New("转存失败"))
	assert.Equal(t, 3, testutil.CollectAndCount(failed))
	assert.InDelta(t, 2, testutil.ToFloat64(failed.WithLabelValues(spec.Service, "delivery")), 0)
	type record struct {
		Svc, Consumer, Stream, Stage string
		Seq, Delivered               uint64
	}
	logged := json.NewDecoder(&logs)
	for _, want := range []record{
		{"data", "data-writer-tdengine", "EVENTS_0", "delivery", 19, 3},
		{"data", "data-writer-usage", "EVENTS_1023", "delivery", 27, 3},
	} {
		var got record
		require.NoError(t, logged.Decode(&got))
		assert.Equal(t, want, got)
	}
}

func TestConsumerExhaustedDLQ(t *testing.T) {
	t.Parallel()
	checkExhaustedDLQ(t, newEnv(t))
}

// checkExhaustedDLQ 保持源流、durable 与补转订阅不变，只让 DLQ 拒收。两次永久错误触发
// 两次直转失败，第三次发布来自服务端实际发出的 MAX_DELIVERIES 通告。
func checkExhaustedDLQ(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	dlq := DLQStream(StreamOptions{})
	dlq.MaxMsgSize = 1
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{}), dlq))
	spec := baseSpec(func(context.Context, *Delivery) error { return Permanent(errors.New("处理失败")) })
	spec.MaxDeliver = 2
	var dead deadLetters
	spec.OnDeadLetter = dead.record
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	stop := startConsumer(t, c)
	select {
	case <-c.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("未完成通告订阅")
	}
	pub := NewPublisher(conn, PublisherOptions{Service: "svc"})
	ack, err := pub.Publish(ctx, taskEvent("iot.svc.job.fail.v1"))
	require.NoError(t, err)
	rejected := conn.metrics.publishErrors.WithLabelValues(StreamDLQ, errKindRejected)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(rejected) == 3 && handled(env, spec.Durable, ResultNak) == 2 &&
			testutil.ToFloat64(conn.metrics.dlqUnconfirmed.WithLabelValues(spec.Service, "advisory_publish")) == 1
	}, 10*time.Second, 10*time.Millisecond)
	stop()
	require.NoError(t, EnsureStreams(ctx, conn.js, DLQStream(StreamOptions{})))
	durable, err := conn.js.Consumer(ctx, StreamTasks, spec.Durable)
	require.NoError(t, err)
	info := durable.CachedInfo()
	assert.Equal(t, ack.Sequence, info.Delivered.Stream)
	assert.Equal(t, uint64(2), info.Delivered.Consumer)
	assert.Zero(t, info.NumPending)
	raw, err := c.stream[StreamTasks].GetMsg(ctx, ack.Sequence)
	require.NoError(t, err)
	assert.Equal(t, ack.Sequence, raw.Sequence)
	assert.Zero(t, streamCount(t, conn.js, StreamDLQ))
	assert.Empty(t, dead.counts())
	assert.Zero(t, handled(env, spec.Durable, ResultDLQ))
	n, err := testutil.GatherAndCount(env.reg, "iot_mq_dlq_unconfirmed_total")
	require.NoError(t, err)
	assert.Equal(t, 3, n, "必须能区分末次写入、补转读取和补转写入的失败")
	failed := conn.metrics.dlqUnconfirmed
	assert.InDelta(t, 1, testutil.ToFloat64(failed.WithLabelValues(spec.Service, "delivery")), 0,
		"早于最后一投的转存失败仍有机会重投")
	assert.Zero(t, testutil.ToFloat64(failed.WithLabelValues(spec.Service, "advisory_read")))
}

func TestNewConsumerPreinitsDLQReasons(t *testing.T) {
	t.Parallel()
	ok := func(context.Context, *Delivery) error { return nil }
	tests := []struct {
		name    string
		mut     func(*ConsumerSpec)
		reasons []string
		stages  int
	}{
		{"默认含通告补转", func(*ConsumerSpec) {}, []string{DLQReasonPermanent, DLQReasonMaxDeliver, DLQReasonAdvisory}, 3},
		{"不订阅通告", func(s *ConsumerSpec) { s.DisableAdvisory = true }, []string{DLQReasonPermanent, DLQReasonMaxDeliver}, 1},
		{"未启用 DLQ", func(s *ConsumerSpec) { s.DisableDLQ = true }, nil, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := newEnv(t)
			spec := baseSpec(ok)
			tt.mut(&spec)
			_, err := NewConsumer(env.conn, spec)
			require.NoError(t, err)
			require.Equal(t, len(tt.reasons), testutil.CollectAndCount(env.conn.metrics.dlq))
			require.Equal(t, tt.stages, testutil.CollectAndCount(env.conn.metrics.dlqUnconfirmed))
			for _, r := range tt.reasons {
				assert.Zero(t, testutil.ToFloat64(env.conn.metrics.dlq.WithLabelValues("svc", spec.Durable, r)), r)
			}
		})
	}
}
