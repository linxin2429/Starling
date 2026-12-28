package sink

import "time"

// 健康状态由同一目标的所有副本共享。认证或策略故障不允许自动半开。
const (
	Closed   = "CLOSED"
	Open     = "OPEN"
	HalfOpen = "HALF_OPEN"
	Blocked  = "BLOCKED"
)

// Circuit 在持有目标运行行锁时读写。每个半开周期只允许一个探测者。
type Circuit struct {
	State                            string
	Failures, Trips                  int32
	ProbeAt, LeaseUntil, RecoveredAt time.Time
	ProbeID                          string
}

// Allow 在领取工作项时检查冷却并抢占一次半开机会。
func (c *Circuit) Allow(attempt string, now time.Time) bool {
	switch c.State {
	case Closed:
		return true
	case HalfOpen:
		if !now.Before(c.LeaseUntil) {
			c.trip(now)
		}
	case Open:
		if !now.Before(c.ProbeAt) {
			c.State, c.ProbeID, c.LeaseUntil = HalfOpen, attempt, now.Add(LeasePeriod)
			return true
		}
	}
	return false
}

// Record 隔离故障归属，IAM、数据库或分组依赖失败不计入目标连续失败。
func (c *Circuit) Record(attempt string, o Outcome, now time.Time) {
	if c.State == Blocked {
		return
	}
	if o.Kind == PolicyBlocked {
		*c = Circuit{State: Blocked}
		return
	}
	if c.State == HalfOpen {
		c.halfOpenResult(attempt, o, now)
		return
	}
	if c.State == Closed {
		switch {
		case o.Fault:
			c.Failures++
			if c.Failures >= 5 {
				c.trip(now)
			}
		case o.Kind == Confirmed:
			c.Failures = 0
		}
	}
}

func (c *Circuit) halfOpenResult(attempt string, o Outcome, now time.Time) {
	if c.ProbeID != attempt {
		return
	}
	switch {
	case o.Kind == Confirmed:
		*c = Circuit{State: Closed, RecoveredAt: now}
	case o.Fault:
		c.trip(now)
	default:
		*c = Circuit{State: Open, Trips: c.Trips, ProbeAt: now.Add(time.Second)}
	}
}

func (c *Circuit) trip(now time.Time) {
	delay := min(5*time.Minute, 30*time.Second<<min(c.Trips, 4))
	*c = Circuit{State: Open, Trips: min(c.Trips+1, 5), ProbeAt: now.Add(delay)}
}

// Rate 对刚恢复的目标分档限速，不让多个副本同时打满出口。
func (c *Circuit) Rate(full int, now time.Time) int {
	switch {
	case c.RecoveredAt.IsZero() || now.Sub(c.RecoveredAt) >= 20*time.Second:
		return full
	case now.Sub(c.RecoveredAt) >= 10*time.Second:
		return max(1, full/2)
	default:
		return max(1, full/4)
	}
}
