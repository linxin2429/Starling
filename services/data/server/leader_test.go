package server

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// 结构变更只能由当前任期执行。任期结束后，写前核对必须拒绝，正在排空的处理也要取消。
func TestLeaseGuard(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	nc, err := nats.Connect(mqtest.RunServer(t))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	e, err := leader.New(ctx, js, leader.Config{}, "schema.data", "a", leader.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	leases, done := make(chan context.Context, 1), make(chan error, 1)
	go func() {
		done <- e.Run(life, func(lease context.Context) error {
			leases <- lease
			<-lease.Done()
			return nil
		})
	}()
	var lease context.Context
	select {
	case lease = <-leases:
	case <-time.After(15 * time.Second):
		t.Fatal("未取得租约")
	}
	guard := leaseGuard(lease, e)
	require.NoError(t, guard(ctx))
	call, release := linkedLease(ctx, lease)
	defer release()
	require.NoError(t, call.Err())

	cancel()
	require.NoError(t, <-done)
	require.ErrorIs(t, guard(ctx), leader.ErrNotLeader)
	<-call.Done()
	late, releaseLate := linkedLease(ctx, lease)
	defer releaseLate()
	require.ErrorIs(t, late.Err(), context.Canceled)
	require.NoError(t, ctx.Err(), "只取消本次处理")
}
