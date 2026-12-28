package security

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type receiver struct {
	failures int
	windows  []Window
	counts   map[string]int
}

func (r *receiver) Report(_ context.Context, w Window) error {
	r.windows = append(r.windows, w)
	if len(r.windows) <= r.failures {
		return errors.New("断网")
	}
	return nil
}

func (r *receiver) SecurityReport(result string) { r.counts[result]++ }

func setup() (*Collector, *receiver, *clock.Fake) {
	clk := clock.NewFake(time.Date(2026, 12, 27, 10, 30, 0, 0, time.UTC))
	sink := &receiver{counts: map[string]int{}}
	return New(clk, sink, sink), sink, clk
}

func TestSecurityReasons(t *testing.T) {
	t.Parallel()
	c, _, clk := setup()
	id := idgen.New()
	start := clk.Now()
	c.Reject(uuid.Nil)
	for _, reason := range []biz.Reason{
		biz.ConnectionLost, biz.ProtocolError, biz.KeepaliveTimeout, biz.SessionTakenOver, biz.NodeDrain, biz.NodeDown,
		biz.Kicked, biz.Disabled, biz.Disconnect, biz.CertificateRevoked, biz.AccessReset, biz.Deleted, biz.UplinkFailed,
		biz.TooFrequent, biz.Suspended,
	} {
		c.Open(id, start)
		c.Close(id, start, start.Add(30*time.Second), reason)
	}
	c.Open(id, start)
	c.Close(id, start, start.Add(30*time.Second+time.Nanosecond), biz.ConnectionLost)
	c.Reject(id)
	c.seal(start.Add(time.Minute))
	require.Len(t, c.queue, 1)
	w := <-c.queue
	assert.Equal(t, id, w.TenantID)
	assert.EqualValues(t, 4, w.RequestID.Version())
	assert.EqualValues(t, 7, w.BootID.Version())
	assert.EqualValues(t, 3, w.ShortSessions)
	assert.EqualValues(t, 1, w.AuthFailures)
	assert.False(t, w.Complete)
	assert.Equal(t, start, w.Start)
	assert.Equal(t, start.Add(time.Minute), w.End)
	other, _, _ := setup()
	assert.NotEqual(t, c.boot, other.boot)
}

func TestSecurityWindowRollover(t *testing.T) {
	t.Parallel()
	c, sink, clk := setup()
	id := idgen.New()
	c.Reject(id)
	clk.Advance(time.Minute)
	c.Reject(id)
	// 下一分钟的拒绝先于后台封桶到达，也不能污染上一个窗口。
	c.seal(clk.Now())
	c.seal(clk.Now())
	require.Len(t, c.queue, 1)
	c.send(t.Context(), <-c.queue)
	assert.EqualValues(t, 1, sink.windows[0].AuthFailures)
	clk.Advance(time.Minute)
	c.seal(clk.Now())
	c.send(t.Context(), <-c.queue)
	assert.EqualValues(t, 1, sink.windows[1].AuthFailures)
	assert.True(t, sink.windows[1].Complete)
	assert.NotEqual(t, sink.windows[0].RequestID, sink.windows[1].RequestID)
	for i := range 5 {
		clk.Advance(time.Minute)
		c.seal(clk.Now())
		require.Len(t, c.queue, 1)
		w := <-c.queue
		assert.True(t, w.Complete)
		assert.Zero(t, w.AuthFailures)
		assert.Equal(t, i == 4, w.Retired)
		c.send(t.Context(), w)
	}
	assert.Empty(t, c.partition(id).tenants)
	clk.Advance(time.Minute)
	c.seal(clk.Now())
	assert.Empty(t, c.queue)
	c.Reject(id)
	clk.Advance(time.Minute)
	c.seal(clk.Now())
	assert.False(t, (<-c.queue).Complete)
}

func TestSecurityDrops(t *testing.T) {
	t.Parallel()
	c, r, clk := setup()
	id := idgen.New()
	c.queue = make(chan Window)
	c.Open(id, clk.Now())
	clk.Advance(time.Minute)
	c.seal(clk.Now())
	c.queue = make(chan Window, 2)
	clk.Advance(time.Minute)
	c.seal(clk.Now())
	w := <-c.queue
	assert.False(t, w.Complete)
	clk.Advance(30 * time.Second)
	c.send(t.Context(), w)
	assert.Empty(t, r.windows)
	c.Close(id, w.Start, w.Start, biz.ConnectionLost)
	assert.Equal(t, 3, r.counts["dropped"])
	c.Reject(id)
	clk.Advance(2 * time.Minute)
	c.Reject(id)
	c.seal(clk.Now().Truncate(time.Minute))
	assert.False(t, (<-c.queue).Complete)
	assert.Equal(t, 4, r.counts["dropped"])
	for i := range perShard {
		other := id
		other[1] = byte(i)
		other[0]++
		c.Reject(other)
	}
	assert.Len(t, c.partition(id).tenants, perShard)
	assert.Equal(t, 5, r.counts["dropped"])
}

func TestSecurityWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, r, clk := setup()
		r.failures = 1
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()
		synctest.Wait()
		c.Reject(idgen.New())
		require.Empty(t, r.windows)
		clk.Advance(time.Minute)
		synctest.Wait()
		require.Len(t, r.windows, 1)
		clk.Advance(100 * time.Millisecond)
		synctest.Wait()
		require.Len(t, r.windows, 2)
		assert.Equal(t, r.windows[0], r.windows[1])
		assert.Equal(t, 1, r.counts["retry"])
		assert.Equal(t, 1, r.counts["sent"])
		cancel()
		require.NoError(t, <-done)
	})
}

func TestSecurityRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, r, clk := setup()
		r.failures = 6
		c.Reject(idgen.New())
		clk.Advance(time.Minute)
		c.seal(clk.Now())
		w := <-c.queue
		go c.send(t.Context(), w)
		for range 5 {
			synctest.Wait()
			clk.Advance(time.Second)
		}
		synctest.Wait()
		require.Len(t, r.windows, 5)
		for _, request := range r.windows {
			assert.Equal(t, w, request)
		}
		assert.Equal(t, 4, r.counts["retry"])
		assert.Equal(t, 1, r.counts["dropped"])
	})
}

func TestSecurityRetirementDuringActivity(t *testing.T) {
	t.Parallel()
	c, _, clk := setup()
	id := idgen.New()
	now := clk.Now()
	c.Open(id, now)
	seal := func() Window {
		t.Helper()
		clk.Advance(time.Minute)
		c.seal(clk.Now())
		require.Len(t, c.queue, 1)
		return <-c.queue
	}
	for range 8 {
		w := seal()
		require.False(t, w.Retired, "a live session excludes retirement")
		c.ack(w)
	}
	c.Close(id, now, clk.Now(), biz.ConnectionLost)
	c.ack(seal())
	for range 4 {
		w := seal()
		require.False(t, w.Retired)
		c.ack(w)
	}
	w := seal()
	require.True(t, w.Retired)
	c.Reject(id)
	c.ack(w)
	next := seal()
	require.False(t, next.Complete)
	require.False(t, next.Retired)
	require.EqualValues(t, 1, next.AuthFailures)
}
