package mq

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamUsage(t *testing.T) {
	t.Parallel()
	conn := newEnv(t).conn
	cfg := TasksStream(StreamOptions{MaxBytes: 1 << 20})
	_, err := conn.StreamUsage(t.Context(), cfg.Name)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	require.NoError(t, EnsureStreams(t.Context(), conn.js, cfg))
	checkUsage(t, conn, cfg)
	cfg = DLQStream(StreamOptions{})
	require.NoError(t, EnsureStreams(t.Context(), conn.js, cfg))
	usage, err := conn.StreamUsage(t.Context(), cfg.Name)
	require.NoError(t, err)
	assert.True(t, usage.HasLeader)
	assert.Zero(t, usage.MaxBytes, "不限容量")
}

func checkUsage(t *testing.T, conn *Conn, cfg jetstream.StreamConfig) {
	t.Helper()
	ctx := t.Context()
	want := StreamUsage{MaxBytes: uint64(cfg.MaxBytes), HasLeader: true}
	got, err := conn.StreamUsage(ctx, cfg.Name)
	require.NoError(t, err)
	require.Equal(t, want, got)
	_, err = conn.js.Publish(ctx, TaskSubject("svc", "job"), []byte("job"))
	require.NoError(t, err)
	s, err := conn.js.Stream(ctx, cfg.Name)
	require.NoError(t, err)
	info := s.CachedInfo()
	if cfg.Replicas > 1 {
		require.NotNil(t, info.Cluster)
		assert.NotEmpty(t, info.Cluster.Leader)
		assert.Len(t, info.Cluster.Replicas, cfg.Replicas-1)
	}
	want.Bytes = info.State.Bytes
	require.Positive(t, want.Bytes)
	got, err = conn.StreamUsage(ctx, cfg.Name)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestConsumerAckFloor(t *testing.T) {
	t.Parallel()
	conn := newEnv(t).conn
	ctx := t.Context()
	const durable = "data-writer"
	require.NoError(t, EnsureStreams(ctx, conn.js, TasksStream(StreamOptions{})))
	_, err := conn.ConsumerAckFloor(ctx, StreamTasks, durable)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
	cons, err := conn.js.CreateConsumer(ctx, StreamTasks, jetstream.ConsumerConfig{
		Durable: durable, AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	for range 2 {
		_, err := conn.js.Publish(ctx, TaskSubject("svc", "job"), []byte("job"))
		require.NoError(t, err)
	}
	first, err := cons.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	second, err := cons.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	check := func(want uint64) {
		t.Helper()
		info, err := cons.Info(ctx)
		require.NoError(t, err)
		floor, err := conn.ConsumerAckFloor(ctx, StreamTasks, durable)
		require.NoError(t, err)
		assert.Equal(t, info.AckFloor.Stream, floor)
		assert.Equal(t, want, floor)
	}
	require.NoError(t, second.DoubleAck(ctx))
	check(0)
	require.NoError(t, first.DoubleAck(ctx))
	check(2)
}

func TestInspectDLQ(t *testing.T) {
	t.Parallel()
	checkDLQ(t, newEnv(t).conn)
}

func checkDLQ(t *testing.T, conn *Conn) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, EnsureStreams(ctx, conn.js, DLQStream(StreamOptions{})))
	const (
		x      = "dlq.svc.svc-writer"
		y      = "dlq.svc.svc-reader"
		z      = "dlq.other.other-writer"
		filter = "dlq.svc.*"
	)
	_, err := conn.DLQNext(ctx, 0, filter)
	require.ErrorIs(t, err, ErrDLQMessageNotFound)
	for _, subject := range []string{x, z, y, x, y, z} {
		m := nats.NewMsg(subject)
		m.Header.Set(HeaderDLQReason, DLQReasonPermanent)
		m.Data = []byte(subject)
		_, err := conn.js.PublishMsg(ctx, m)
		require.NoError(t, err)
	}
	require.NoError(t, conn.DLQDelete(ctx, 3))
	stats, err := conn.DLQStats(ctx, filter)
	require.NoError(t, err)
	require.Equal(t, DLQStats{LastSeq: 6, Subjects: map[string]uint64{x: 2, y: 1}}, stats)
	counts := map[string]uint64{}
	var from uint64
	for _, seq := range []uint64{1, 4, 5} {
		next, err := conn.DLQNext(ctx, from, filter)
		require.NoError(t, err)
		require.Equal(t, seq, next.Sequence)
		msg, err := conn.DLQGet(ctx, seq)
		require.NoError(t, err)
		assert.Equal(t, msg, next)
		assert.False(t, next.Time.IsZero())
		assert.Equal(t, DLQReasonPermanent, next.Header.Get(HeaderDLQReason))
		assert.Equal(t, []byte(next.Subject), next.Data)
		counts[next.Subject]++
		from = seq + 1
	}
	assert.Equal(t, stats.Subjects, counts)
	_, err = conn.DLQNext(ctx, from, filter)
	require.ErrorIs(t, err, ErrDLQMessageNotFound)
	for _, seq := range []uint64{0, 3, 7} {
		_, err := conn.DLQGet(ctx, seq)
		assert.ErrorIs(t, err, ErrDLQMessageNotFound)
		assert.ErrorIs(t, conn.DLQDelete(ctx, seq), ErrDLQMessageNotFound)
	}
}

func TestInspectDLQErrors(t *testing.T) {
	t.Parallel()
	conn := newEnv(t).conn
	ctx := t.Context()
	for _, filter := range []string{">", "dlq.", "dlq..*", "dlq.>.other", "dom.*"} {
		_, err := conn.DLQStats(ctx, filter)
		assert.ErrorIs(t, err, ErrInvalidSubject, filter)
		_, err = conn.DLQNext(ctx, 1, filter)
		assert.ErrorIs(t, err, ErrInvalidSubject, filter)
	}
	_, err := conn.DLQStats(ctx, "dlq.>")
	assert.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	_, err = conn.DLQGet(ctx, 1)
	assert.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	assert.ErrorIs(t, conn.DLQDelete(ctx, 1), jetstream.ErrStreamNotFound)
}
