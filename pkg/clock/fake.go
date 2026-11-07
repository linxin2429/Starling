package clock

import (
	"sort"
	"sync"
	"time"
)

// Fake 是可手动推进的时钟，仅用于测试。
//
// 定时器与周期定时器只会在 Advance / Set 推进时间时触发；
// 通道容量为 1，与标准库一致，未及时消费的周期触发会被丢弃。
type Fake struct {
	mu      sync.Mutex
	now     time.Time
	waiters []*fakeWaiter
}

type fakeWaiter struct {
	fireAt  time.Time
	period  time.Duration // >0 表示周期定时器
	ch      chan time.Time
	stopped bool
}

// NewFake 创建从 start 开始的测试时钟。
func NewFake(start time.Time) *Fake {
	return &Fake{now: start}
}

// Now 返回当前（虚拟）时间。
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// Since 返回自 t 起经过的（虚拟）时长。
func (f *Fake) Since(t time.Time) time.Duration { return f.Now().Sub(t) }

// Until 返回距 t 的（虚拟）剩余时长。
func (f *Fake) Until(t time.Time) time.Duration { return t.Sub(f.Now()) }

// After 在虚拟时间推进 d 之后向通道发送时间。
func (f *Fake) After(d time.Duration) <-chan time.Time { return f.NewTimer(d).C() }

// NewTimer 创建虚拟一次性定时器。
func (f *Fake) NewTimer(d time.Duration) Timer {
	w := f.add(d, 0)
	return &fakeTimer{f: f, w: w}
}

// NewTicker 创建虚拟周期定时器；d 必须大于 0。
func (f *Fake) NewTicker(d time.Duration) Ticker {
	if d <= 0 {
		panic("clock: 非正的 Ticker 周期") // 与标准库 time.NewTicker 行为保持一致
	}
	w := f.add(d, d)
	return &fakeTicker{f: f, w: w}
}

// Advance 将虚拟时间推进 d，并触发期间到期的全部定时器。
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	target := f.now.Add(d)
	f.mu.Unlock()
	f.Set(target)
}

// Set 将虚拟时间设置为 t（不可回退），并触发期间到期的全部定时器。
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t.Before(f.now) {
		return
	}
	for {
		w := f.nextDue(t)
		if w == nil {
			break
		}
		f.now = w.fireAt
		select {
		case w.ch <- w.fireAt:
		default: // 与标准库一致：未消费则丢弃
		}
		if w.period > 0 {
			w.fireAt = w.fireAt.Add(w.period)
		} else {
			w.stopped = true
		}
	}
	f.now = t
	f.compact()
}

// Waiters 返回尚未触发的定时器数量（用于测试中等待被测代码注册定时器）。
func (f *Fake) Waiters() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, w := range f.waiters {
		if !w.stopped {
			n++
		}
	}
	return n
}

func (f *Fake) add(d, period time.Duration) *fakeWaiter {
	f.mu.Lock()
	defer f.mu.Unlock()
	w := &fakeWaiter{fireAt: f.now.Add(d), period: period, ch: make(chan time.Time, 1)}
	f.waiters = append(f.waiters, w)
	return w
}

// nextDue 返回 t 之前最早到期且未停止的定时器；调用方需持有锁。
func (f *Fake) nextDue(t time.Time) *fakeWaiter {
	sort.SliceStable(f.waiters, func(i, j int) bool { return f.waiters[i].fireAt.Before(f.waiters[j].fireAt) })
	for _, w := range f.waiters {
		if !w.stopped && !w.fireAt.After(t) {
			return w
		}
	}
	return nil
}

// compact 清理已停止的定时器；调用方需持有锁。
func (f *Fake) compact() {
	live := f.waiters[:0]
	for _, w := range f.waiters {
		if !w.stopped {
			live = append(live, w)
		}
	}
	f.waiters = live
}

func (f *Fake) stop(w *fakeWaiter) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	active := !w.stopped
	w.stopped = true
	return active
}

func (f *Fake) reset(w *fakeWaiter, d time.Duration, periodic bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	active := !w.stopped
	if !active {
		f.waiters = append(f.waiters, w)
	}
	w.stopped = false
	w.fireAt = f.now.Add(d)
	if periodic {
		w.period = d
	}
	return active
}

type fakeTimer struct {
	f *Fake
	w *fakeWaiter
}

func (t *fakeTimer) C() <-chan time.Time        { return t.w.ch }
func (t *fakeTimer) Stop() bool                 { return t.f.stop(t.w) }
func (t *fakeTimer) Reset(d time.Duration) bool { return t.f.reset(t.w, d, false) }

type fakeTicker struct {
	f *Fake
	w *fakeWaiter
}

func (t *fakeTicker) C() <-chan time.Time   { return t.w.ch }
func (t *fakeTicker) Stop()                 { t.f.stop(t.w) }
func (t *fakeTicker) Reset(d time.Duration) { t.f.reset(t.w, d, true) }
