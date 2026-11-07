// Package clock 提供可注入的时钟抽象。
//
// 业务代码禁止直接调用 time.Now / time.After 等函数，统一通过 Clock 获取时间，
// 以便单元测试使用 Fake 精确控制时间流逝。
package clock

import "time"

// Clock 是时间来源的抽象。
type Clock interface {
	// Now 返回当前时间。
	Now() time.Time
	// Since 返回自 t 起经过的时长。
	Since(t time.Time) time.Duration
	// Until 返回距 t 的剩余时长。
	Until(t time.Time) time.Duration
	// After 在 d 之后向返回的通道发送当时的时间。
	After(d time.Duration) <-chan time.Time
	// NewTimer 创建一次性定时器。
	NewTimer(d time.Duration) Timer
	// NewTicker 创建周期定时器。
	NewTicker(d time.Duration) Ticker
}

// Timer 是一次性定时器的抽象，语义与 *time.Timer 一致。
type Timer interface {
	// C 返回到期时接收时间的通道。
	C() <-chan time.Time
	// Stop 停止定时器，若定时器此前仍在等待则返回 true。
	Stop() bool
	// Reset 重置定时器在 d 之后到期，若定时器此前仍在等待则返回 true。
	Reset(d time.Duration) bool
}

// Ticker 是周期定时器的抽象，语义与 *time.Ticker 一致。
type Ticker interface {
	// C 返回周期性接收时间的通道。
	C() <-chan time.Time
	// Stop 停止定时器。
	Stop()
	// Reset 以新的周期重置定时器。
	Reset(d time.Duration)
}

// Real 返回基于系统时间的时钟。
func Real() Clock { return realClock{} }

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) Since(t time.Time) time.Duration        { return time.Since(t) }
func (realClock) Until(t time.Time) time.Duration        { return time.Until(t) }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
func (realClock) NewTimer(d time.Duration) Timer         { return &realTimer{t: time.NewTimer(d)} }
func (realClock) NewTicker(d time.Duration) Ticker       { return &realTicker{t: time.NewTicker(d)} }

type realTimer struct{ t *time.Timer }

func (r *realTimer) C() <-chan time.Time        { return r.t.C }
func (r *realTimer) Stop() bool                 { return r.t.Stop() }
func (r *realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }

type realTicker struct{ t *time.Ticker }

func (r *realTicker) C() <-chan time.Time   { return r.t.C }
func (r *realTicker) Stop()                 { r.t.Stop() }
func (r *realTicker) Reset(d time.Duration) { r.t.Reset(d) }
