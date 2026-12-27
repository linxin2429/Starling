package schema

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
)

type progress struct {
	script            bool
	read, write       int
	last              int64
	state, code       string
	writeErr, readErr error
}

func (p *progress) Enqueue(context.Context, Target) (int64, error) {
	p.write++
	return 5, p.writeErr
}

func (p *progress) Status(context.Context, Target) (int64, string, string, error) {
	p.read++
	if p.script {
		// 第一次只完成旧序号，第二次出现了更新请求，第三次才完成全部序号。
		switch p.read {
		case 1:
			return 4, "done", "", nil
		case 2:
			return 5, "pending", "", nil
		}
	}
	return p.last, p.state, p.code, p.readErr
}

func (p *progress) Probe(context.Context) error { return p.readErr }

func compensation() (*Compensator, *progress, *models) {
	s := modelSource()
	p := &progress{last: 5, state: "done"}
	c := &Compensator{
		Clock: clock.Real(), Wait: time.Second, Requests: p,
		Cache:   NewCache(s, Options{Clock: clock.Real()}),
		Breaker: circuit.New(circuit.Options{Clock: clock.Real(), Failures: 3}),
	}
	return c, p, s
}

func TestWaitAndRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, p, s := compensation()
		target := ProductTable("iot_d30", productKey())
		p.last = 6
		p.script = true
		ctx := t.Context()
		got := make(chan error, 5)
		for range 5 {
			go func() { got <- c.Compensate(ctx, target) }()
		}
		synctest.Wait()
		<-time.After(220 * time.Millisecond)
		synctest.Wait()
		require.Empty(t, got)
		for range 5 {
			require.NoError(t, <-got)
		}
		assert.Equal(t, 1, p.write)
		assert.Equal(t, 1, s.calls)
		assert.Equal(t, 3, p.read)
		require.NoError(t, c.Compensate(ctx, target))
		assert.Equal(t, 2, s.calls)
		require.NoError(t, c.Compensate(ctx, Target{Database: "iot_d90", Stable: Commands}))
		assert.Equal(t, 2, s.calls)
	})
}

func TestFailedRequestExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, reason := range []error{ErrProductNotFound, ErrConflict, ErrBudget, ErrDatabaseMissing} {
			c, p, _ := compensation()
			p.state, p.code = "failed", FailureCode(reason)
			target := ProductTable("iot_d90", productKey())
			for range 2 {
				require.ErrorIs(t, c.Compensate(t.Context(), target), reason)
			}
			assert.Equal(t, 1, p.write)
			p.state = "done"
			<-time.After(30 * time.Second)
			require.NoError(t, c.Compensate(t.Context(), target))
			assert.Equal(t, 2, p.write)
		}
	})
}

func TestChannelFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, p, _ := compensation()
		ctx := t.Context()
		target := ProductTable("iot_d90", productKey())
		p.state = "pending"
		start := time.Now()
		require.ErrorIs(t, c.Compensate(ctx, target), context.DeadlineExceeded)
		assert.Equal(t, c.Wait, time.Since(start))
		assert.False(t, c.Breaker.IsOpen())
		p.state = "failed"
		require.ErrorIs(t, c.Compensate(ctx, target), ErrInvalidSchema)
		p.readErr = errors.New("pg")
		require.ErrorIs(t, c.Compensate(ctx, target), p.readErr)
		p.writeErr = p.readErr
		for range 2 {
			require.ErrorIs(t, c.Compensate(ctx, target), p.writeErr)
		}
		assert.True(t, c.Breaker.IsOpen())
		require.ErrorIs(t, c.Compensate(ctx, target), biz.ErrUnavailable)
		assert.Equal(t, 5, p.write)
	})
}
