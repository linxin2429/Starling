package circuit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

type consumer struct{ pauses, resumes int }

func (c *consumer) Pause()  { c.pauses++ }
func (c *consumer) Resume() { c.resumes++ }

func TestGateOverlappingReasons(t *testing.T) {
	t.Parallel()
	var g Gate
	normal, leader := new(consumer), new(consumer)
	remove := g.Attach(normal)
	g.Set("tdengine", true)
	g.Set("product", true)
	release := g.Attach(leader)
	assert.Equal(t, 1, leader.pauses)
	g.Set("tdengine", false)
	assert.True(t, g.Paused())
	assert.Zero(t, normal.resumes)
	release()
	release()
	g.Set("product", false)
	assert.False(t, g.Paused())
	assert.Equal(t, 1, normal.pauses)
	assert.Equal(t, 1, normal.resumes)
	assert.Zero(t, leader.resumes)
	remove()
}

func TestTDRecoveryRequiresSuccessfulWrites(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		clk := clock.NewFake(time.Unix(100, 0))
		var states []State
		b := New(Options{
			Clock: clk, Failures: 3, Successes: 2, RecoveryWrites: 3,
			Interval: 5 * time.Second, MaxInterval: 30 * time.Second, OnChange: func(s State) { states = append(states, s) },
		})
		var wg sync.WaitGroup
		var probes int
		wg.Go(func() {
			err := b.Run(ctx, func(context.Context, Target) error {
				probes++
				if probes == 1 {
					return errors.New("连不上")
				}
				return nil
			})
			assert.NoError(t, err)
		})
		for range 2 {
			assert.False(t, b.Failure(Write, Target{}))
			b.Success(Read)
		}
		assert.True(t, b.Failure(Write, Target{}))
		synctest.Wait()
		advance := func(d time.Duration) { clk.Advance(d); synctest.Wait() }
		advance(5 * time.Second)
		advance(9 * time.Second)
		require.Equal(t, 1, probes)
		advance(time.Second)
		assert.True(t, b.IsOpen())
		advance(10 * time.Second)
		require.Equal(t, Recovering, b.State())
		b.Success(Read)
		b.Success(Write)
		require.True(t, b.Failure(Write, Target{}))
		synctest.Wait()
		advance(20 * time.Second)
		advance(20 * time.Second)
		require.Equal(t, Recovering, b.State())
		for range 3 {
			b.Success(Write)
		}
		assert.Equal(t, []State{Open, Recovering, Open, Recovering, Closed}, states)
		assert.Equal(t, Closed, b.State())
		b.Trip()
		synctest.Wait()
		advance(5 * time.Second)
		assert.Equal(t, 6, probes)
		cancel()
		wg.Wait()
	})
}

func TestValkeyWindowAndFailedShard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		clk := clock.NewFake(time.Unix(100, 0))
		b := New(Options{Clock: clk, Failures: 10, Window: 10 * time.Second, Successes: 2, Interval: 2 * time.Second})
		b.Failure(Write, Target{})
		clk.Advance(11 * time.Second)
		for range 9 {
			require.False(t, b.Failure(Write, Target{}))
			b.Success(Write)
		}
		require.True(t, b.Failure(Write, Target{}))
		device := Target{TenantID: uuid.New(), ID: uuid.New()}
		require.True(t, b.Failure(Write, device))
		var wg sync.WaitGroup
		wg.Go(func() {
			assert.NoError(t, b.Run(ctx, func(_ context.Context, target Target) error {
				assert.Equal(t, device, target)
				return nil
			}))
		})
		synctest.Wait()
		for range 2 {
			clk.Advance(2 * time.Second)
			synctest.Wait()
		}
		assert.Equal(t, Closed, b.State())
		cancel()
		wg.Wait()
	})
}
