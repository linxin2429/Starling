package clock_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

var epoch = time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC)

func received(ch <-chan time.Time) (time.Time, bool) {
	select {
	case v := <-ch:
		return v, true
	default:
		return time.Time{}, false
	}
}

func TestRealClock(t *testing.T) {
	t.Parallel()
	c := clock.Real()
	start := c.Now()
	assert.GreaterOrEqual(t, c.Since(start), time.Duration(0))
	assert.Greater(t, c.Until(start.Add(time.Hour)), time.Duration(0))

	tm := c.NewTimer(time.Millisecond)
	<-tm.C()
	assert.False(t, tm.Stop())
	assert.False(t, tm.Reset(time.Hour))
	assert.True(t, tm.Stop())

	tk := c.NewTicker(time.Millisecond)
	<-tk.C()
	tk.Reset(time.Hour)
	tk.Stop()
	<-c.After(time.Millisecond)
}

func TestFakeNowAndSet(t *testing.T) {
	t.Parallel()
	f := clock.NewFake(epoch)
	assert.Equal(t, epoch, f.Now())
	f.Advance(time.Minute)
	assert.Equal(t, time.Minute, f.Since(epoch))
	assert.Equal(t, time.Minute, f.Until(epoch.Add(2*time.Minute)))
	f.Set(epoch) // 不可回退
	assert.Equal(t, epoch.Add(time.Minute), f.Now())
}

func TestFakeTimer(t *testing.T) {
	t.Parallel()
	f := clock.NewFake(epoch)
	tm := f.NewTimer(10 * time.Second)
	assert.Equal(t, 1, f.Waiters())

	f.Advance(9 * time.Second)
	_, ok := received(tm.C())
	assert.False(t, ok)

	f.Advance(time.Second)
	v, ok := received(tm.C())
	require.True(t, ok)
	assert.Equal(t, epoch.Add(10*time.Second), v)
	assert.Equal(t, 0, f.Waiters())
	assert.False(t, tm.Stop(), "已触发的定时器 Stop 返回 false")

	assert.False(t, tm.Reset(5*time.Second), "已停止的定时器 Reset 返回 false")
	assert.True(t, tm.Stop())
	f.Advance(time.Hour)
	_, ok = received(tm.C())
	assert.False(t, ok, "停止后不再触发")

	tm2 := f.NewTimer(time.Second)
	assert.True(t, tm2.Reset(3*time.Second))
	f.Advance(2 * time.Second)
	_, ok = received(tm2.C())
	assert.False(t, ok)
	f.Advance(time.Second)
	_, ok = received(tm2.C())
	assert.True(t, ok)
}

func TestFakeTickerAndAfter(t *testing.T) {
	t.Parallel()
	f := clock.NewFake(epoch)
	tk := f.NewTicker(time.Second)
	after := f.After(1500 * time.Millisecond)

	f.Advance(time.Second)
	v, ok := received(tk.C())
	require.True(t, ok)
	assert.Equal(t, epoch.Add(time.Second), v)

	f.Advance(3 * time.Second) // 通道容量 1，多余的触发被丢弃
	_, ok = received(tk.C())
	assert.True(t, ok)
	_, ok = received(tk.C())
	assert.False(t, ok)
	_, ok = received(after)
	assert.True(t, ok)

	tk.Reset(10 * time.Second)
	f.Advance(9 * time.Second)
	_, ok = received(tk.C())
	assert.False(t, ok)
	f.Advance(time.Second)
	_, ok = received(tk.C())
	assert.True(t, ok)

	tk.Stop()
	f.Advance(time.Minute)
	_, ok = received(tk.C())
	assert.False(t, ok)
	assert.Panics(t, func() { f.NewTicker(0) })
}
