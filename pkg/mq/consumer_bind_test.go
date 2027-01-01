package mq

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestBindExisting(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	env := newEnv(t)
	s, err := env.conn.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: gapStream, Subjects: []string{"gap.>"}, Storage: jetstream.MemoryStorage,
	})
	require.NoError(t, err)
	spec := gapSpec(new(atomic.Int32), func(context.Context) error { return nil })
	spec.BindExisting = true
	_, err = NewConsumer(env.conn, spec)
	require.ErrorContains(t, err, "BindExisting")
	spec.OnGap = nil
	spec.FilterSubjects = []string{"gap.one"}
	c, err := NewConsumer(env.conn, spec)
	require.NoError(t, err)
	_, err = c.ensure(ctx, gapStream)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
	saved, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: gapDurable, FilterSubject: "gap.one", MaxDeliver: ServerMaxDeliver, AckWait: spec.AckWait,
		MaxAckPending: DefaultMaxAckPending, AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	existing, err := c.ensure(ctx, gapStream)
	require.NoError(t, err)
	require.Equal(t, saved.CachedInfo().Created, existing.CachedInfo().Created)
	c.spec.FilterSubjects = []string{"gap.two"}
	_, err = c.ensure(ctx, gapStream)
	require.ErrorContains(t, err, "过滤范围")
	info, err := saved.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, "gap.one", info.Config.FilterSubject)
	c.spec.FilterSubjects = []string{"gap.one"}
	info.Config.MaxDeliver = spec.MaxDeliver
	_, err = s.UpdateConsumer(ctx, info.Config)
	require.NoError(t, err)
	_, err = c.ensure(ctx, gapStream)
	require.ErrorContains(t, err, "参数", "服务端限制投递次数的预置 durable 不能绑定")
}
