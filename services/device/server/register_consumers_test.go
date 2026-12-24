package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/health"
)

func TestConsumerStartup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ first, second string }{
		{productDeletedDurable, statusDurable},
		{statusDurable, productDeletedDurable},
	} {
		t.Run(tc.first+"先就绪", func(t *testing.T) {
			ready := health.NewRegistry(0, 0)
			ready.SetReady(true)
			first, second := make(chan struct{}), make(chan struct{})
			var disconnected atomic.Bool
			ready.Register(
				health.Func("nats", func(context.Context) error {
					if disconnected.Load() {
						return errors.New("NATS 已断开")
					}
					return nil
				}),
				consumerStartup(tc.first, first),
				consumerStartup(tc.second, second),
			)
			ctx := t.Context()
			initial := ready.Readiness(ctx)
			require.False(t, initial.Up())
			for _, name := range []string{tc.first, tc.second} {
				assert.Equal(t, health.StatusDown, initial.Checks[name].Status)
				assert.Contains(t, initial.Checks[name].Error, "durable")
			}
			assert.True(t, ready.Liveness(ctx).Up())

			close(first)
			partial := ready.Readiness(ctx)
			require.False(t, partial.Up())
			assert.Equal(t, health.StatusUp, partial.Checks[tc.first].Status)
			assert.Equal(t, health.StatusDown, partial.Checks[tc.second].Status)

			close(second)
			require.True(t, ready.Readiness(ctx).Up())
			disconnected.Store(true)
			outage := ready.Readiness(ctx)
			require.False(t, outage.Up())
			assert.Equal(t, health.StatusDown, outage.Checks["nats"].Status)
			assert.Equal(t, health.StatusUp, outage.Checks[tc.first].Status)
			assert.Equal(t, health.StatusUp, outage.Checks[tc.second].Status)
			disconnected.Store(false)
			assert.True(t, ready.Readiness(ctx).Up())
		})
	}
}
