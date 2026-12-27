package scriptclient

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
)

type observedClock struct {
	*clock.Fake
	started chan time.Duration
}

func manualClock() *observedClock {
	return &observedClock{Fake: clock.NewFake(time.Unix(0, 0)), started: make(chan time.Duration, 16)}
}

func (c *observedClock) NewTimer(d time.Duration) clock.Timer {
	timer := c.Fake.NewTimer(d)
	c.started <- d
	return timer
}

func read[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("等待测试事件超时")
		var zero T
		return zero
	}
}

// 等待测试事件再推进时钟，避免探测协程注册定时器前就推进时间导致测试失效。
func (c *observedClock) advance(t *testing.T, expected time.Duration) {
	t.Helper()
	require.Equal(t, expected, read(t, c.started))
	c.Advance(expected)
}

func TestInflightLimits(t *testing.T) {
	t.Parallel()
	clk := manualClock()
	cfg := config()
	cfg.MaxInFlightPerTenant, cfg.MaxInFlightPerPool = 2, 3
	cfg.PoolBreaker.Failures = 1
	entered := make(chan string, 10)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	svc := &server{run: func(ctx context.Context, ref *scriptv1.ScriptRef, in []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		entered <- ref.GetTenantId()
		select {
		case <-release:
			return echo(in), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	c := fakeClient(t, cfg, map[string]*server{"p0": svc}, WithClock(clk))
	a, b, d := script(), script(), script()
	b.TenantID[15]++
	d.TenantID[15] += 2
	run := func(call func(context.Context, ScriptRef, []Input) ([]Output, error), ref ScriptRef) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := call(t.Context(), ref, input(1)); done <- err }()
		return done
	}
	d1 := run(c.Decode, a)
	assert.Equal(t, a.TenantID.String(), read(t, entered))
	d2 := run(c.Encode, a)
	assert.Equal(t, a.TenantID.String(), read(t, entered))
	d3 := run(c.Transform, b)
	assert.Equal(t, b.TenantID.String(), read(t, entered))

	same := run(c.Transform, a)
	clk.advance(t, 200*time.Millisecond)
	err := read(t, same)
	require.ErrorIs(t, err, ErrTenantOverloaded)
	assert.NotErrorIs(t, err, ErrPoolUnavailable)
	other := run(c.Decode, d)
	clk.advance(t, 200*time.Millisecond)
	err = read(t, other)
	require.ErrorIs(t, err, ErrNotSent)
	assert.ErrorIs(t, err, ErrPoolUnavailable)
	assert.Empty(t, entered)
	_, err = c.RunDraft(t.Context(), a.TenantID, a.ProductID, "source", draftFunction, Input{ID: "draft"})
	assert.NoError(t, err)
	unblock()
	for _, ch := range []<-chan error{d1, d2, d3} {
		require.NoError(t, read(t, ch))
	}
	assert.Empty(t, c.quota.users)
	assert.Empty(t, c.scripts.keys)
	assert.True(t, c.PoolAvailable("p0"))
}

func TestTotalWaitBudget(t *testing.T) {
	t.Parallel()
	clk := manualClock()
	cfg := config()
	cfg.MaxInFlightPerTenant, cfg.MaxInFlightPerPool = 1, 1
	cfg.TenantWait = time.Second
	c := fakeClient(t, cfg, nil, WithClock(clk))
	q := &c.quota
	ref := script()
	// 占住唯一的名额，使后来的调用排队。
	require.True(t, q.join(newTicket(ref, decode, input(1))))
	pool := c.pools["p0"].slots
	pool <- struct{}{}
	done := make(chan error, 1)
	go func() {
		_, err := c.Encode(t.Context(), ref, input(1))
		done <- err
	}()
	require.Equal(t, time.Second, read(t, clk.started))
	clk.Advance(700 * time.Millisecond)
	q.leave(ref.TenantID)
	clk.advance(t, 300*time.Millisecond)
	assert.ErrorIs(t, read(t, done), ErrNotSent)
	<-pool
	assert.Empty(t, q.users)
	assert.True(t, c.PoolAvailable("p0"))
}

func TestCancelWhileWaiting(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MaxInFlightPerPool = 1
	clk := manualClock()
	c := fakeClient(t, cfg, nil, WithClock(clk))
	pool := c.pools["p0"].slots
	pool <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.Decode(ctx, script(), input(1))
		done <- err
	}()
	require.Equal(t, 200*time.Millisecond, read(t, clk.started))
	cancel()
	assert.ErrorIs(t, read(t, done), context.Canceled)
	<-pool
	assert.Empty(t, c.quota.users)
	assert.Zero(t, clk.Waiters())
}

func TestCancellationDuringRPC(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.PoolBreaker.Failures = 1
	entered := make(chan struct{}, 1)
	svc := &server{run: func(ctx context.Context, _ *scriptv1.ScriptRef, _ []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	c := fakeClient(t, cfg, map[string]*server{"p0": svc})
	for range 8 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { _, err := c.Decode(ctx, script(), input(1)); done <- err }()
		read(t, entered)
		cancel()
		assert.ErrorIs(t, read(t, done), context.Canceled)
	}
	assert.Empty(t, c.scripts.keys)
	assert.Empty(t, c.quota.users)
	assert.True(t, c.PoolAvailable("p0"))
}

func TestBudget(t *testing.T) {
	t.Parallel()
	assert.True(t, fits(1266666667*time.Nanosecond, 16))
	assert.False(t, fits(1266666666*time.Nanosecond, 16))
	assert.False(t, fits(266*time.Millisecond, 1))
	assert.True(t, fits(time.Second, 12))

	// 每批 16 条 × 40 ms；前两批执行后只剩 720 ms，不再发出第三批。
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		slow := func(ctx context.Context, _ string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
			in := req.(*scriptv1.DecodeRawRequest).GetInputs()
			calls.Add(1)
			select {
			case <-time.After(time.Duration(len(in)) * 40 * time.Millisecond):
				reply.(*scriptv1.DecodeRawResponse).Outputs = echo(in)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		c := startClient(t, config(), nil, slog.New(slog.DiscardHandler), WithDialOptions(grpc.WithUnaryInterceptor(slow)))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		out, err := c.Decode(ctx, script(), input(64))
		require.ErrorIs(t, err, ErrNotSent)
		require.EqualValues(t, 2, calls.Load())
		for i, v := range out {
			if i < 32 {
				assert.NoError(t, v.Err)
				assert.EqualValues(t, 200, v.DeviceCode)
			} else {
				assert.ErrorIs(t, v.Err, ErrNotSent)
				assert.Zero(t, v.DeviceCode)
			}
			assert.NotEqual(t, scriptv1.ScriptOutput_STATUS_TIMEOUT, v.Status)
		}
	})
}

func TestNoTimeAtStart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancel()
	c := fakeClient(t, config(), nil)
	_, err := c.Decode(ctx, script(), input(1))
	assert.ErrorIs(t, err, ErrNotSent)
	assert.False(t, errors.Is(err, ErrTenantOverloaded))
}
