package ruleengine

import (
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

const (
	minuteDay  = 24 * 60
	minuteWeek = 7 * minuteDay
	maxWait    = 7 * 24 * time.Hour
)

func validDuration(d, lower, upper time.Duration) bool {
	return d >= lower && d <= upper && d%time.Millisecond == 0
}

func makeCalendar(c Calendar) (calendar, bool) {
	if len(c.Intervals) == 0 {
		return calendar{}, c.TimeZone == "" && c.TZDBVersion == ""
	}
	zone, err := cronexpr.Location(c.TimeZone, c.TZDBVersion)
	if err != nil || len(c.Intervals) > 64 {
		return calendar{}, false
	}
	cal := calendar{zone: zone, minutes: make([]uint64, (minuteWeek+63)/64)}
	for _, r := range c.Intervals {
		if r.Day < time.Sunday || r.Day > time.Saturday || r.Start < 0 || r.Start >= minuteDay ||
			r.End < 0 || r.End > minuteDay || r.End == r.Start {
			return calendar{}, false
		}
		end := r.End
		if end < r.Start {
			end += minuteDay
		}
		for n := r.Start; n < end; n++ {
			index := (int(r.Day)*minuteDay + n) % minuteWeek
			cal.minutes[index/64] |= 1 << (index % 64)
		}
	}
	return cal, true
}

func (c calendar) open(t time.Time) bool {
	if c.zone == nil {
		return true
	}
	local := t.In(c.zone)
	i := int(local.Weekday())*minuteDay + local.Hour()*60 + local.Minute()
	return c.minutes[i/64]&(1<<(i%64)) != 0
}

// 只沿 UTC 绝对分钟前进，春季缺失和秋季重复的本地分钟遵循实际区间。
// 从首个命中到当前业务截止最多七天，只在跨等待的输入上调用。
func (c calendar) end(from, through time.Time) time.Time {
	if c.zone == nil || through.IsZero() {
		return time.Time{}
	}
	t := from.Truncate(time.Minute)
	for i := 0; i <= minuteWeek; i++ {
		t = t.Add(time.Minute)
		if t.After(through) {
			break
		}
		if !c.open(t) {
			return t
		}
	}
	return time.Time{}
}

// Budget 是逻辑规则在同一租户共享的令牌桶，NanoTokens 用十亿分之一令牌计量。
type Budget struct {
	At         time.Time
	NanoTokens int64
}

// Admit 计算一次新执行的业务额度，返回新桶、对象上次获准时刻和拒绝原因。
// 宿主在同一事务重检并保存，不在回执、重投和必要的恢复时重复扣减。
func (p *Plan) Admit(at time.Time, before Budget, last time.Time, recovery bool) (Budget, time.Time, string) {
	if recovery {
		return before, last, ""
	}
	g := p.def.Guard
	if !last.IsZero() && at.Before(last.Add(g.Cooldown)) {
		return before, last, "COOLDOWN"
	}
	rate := int64(g.Rate)
	if rate == 0 {
		rate = 100
	}
	capacity := rate * int64(time.Second)
	after := before
	if after.At.IsZero() {
		after = Budget{At: at, NanoTokens: capacity}
	}
	elapsed := min(time.Second, max(time.Duration(0), at.Sub(after.At)))
	after.NanoTokens = min(capacity, max(int64(0), min(after.NanoTokens, capacity))+int64(elapsed)*rate)
	if at.After(after.At) {
		after.At = at
	}
	if after.NanoTokens < int64(time.Second) {
		return after, last, "RATE_LIMITED"
	}
	after.NanoTokens -= int64(time.Second)
	return after, at, ""
}
