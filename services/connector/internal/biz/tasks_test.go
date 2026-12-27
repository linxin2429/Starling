package biz

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestTasksShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		tasks := NewTasks()
		run := func(ctx context.Context) <-chan bool {
			done := make(chan bool, 1)
			require.True(t, tasks.Go(func() {
				done <- Delay(ctx, clk, time.Second, tasks.Done())
			}))
			synctest.Wait()
			return done
		}
		normal := run(t.Context())
		clk.Advance(time.Second)
		require.True(t, <-normal)
		ctx, cancel := context.WithCancel(t.Context())
		canceled := run(ctx)
		cancel()
		require.False(t, <-canceled)

		pending := run(t.Context())
		var stop sync.WaitGroup
		for range 4 {
			stop.Go(tasks.Stop)
		}
		stop.Wait()
		require.False(t, <-pending)
		require.False(t, tasks.Go(func() { t.Error("节点退出后启动了任务") }))
	})
}

func TestConnectionIdentity(t *testing.T) {
	k, err := ParseKey("product0.device-1")
	require.NoError(t, err)
	require.Equal(t, "product0.device-1", k.ClientID())
	s := Session{Device: Device{Key: k}}
	require.Empty(t, s.ConnectionID())
	s.Epoch = 7
	require.Equal(t, "product0.device-1#7", s.ConnectionID())
	_, err = ParseKey(s.ConnectionID())
	require.Error(t, err, "设备不能伪造引擎内部的带代次标识")
	received := time.Unix(1700000000, 0)
	up := NewEnvelope(s, ConnectEvent, received)
	down := NewEnvelope(s, DisconnectEvent, received)
	require.Equal(t, received, up.Message.Received)
	require.Equal(t, s, up.Session)
	require.NotEqual(t, up.ID, down.ID)
}
