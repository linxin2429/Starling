package job

import (
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Window 是按当地墙上时间判断的半开区间。nil 表示全天开放。
type Window struct {
	loc        *time.Location
	days       [7]bool
	start, end int
}

// NewWindow 固定随构建发布的时区，跨午夜窗口按开始日判断星期。
func NewWindow(zone string, days []time.Weekday, start, end int) (*Window, error) {
	version := cronexpr.Version
	if zone == "UTC" {
		version = "UTC"
	}
	loc, err := cronexpr.Location(zone, version)
	if errors.Is(err, cronexpr.ErrZone) {
		return nil, errorx.InvalidField("window.time_zone", "时区未登记")
	}
	if err != nil {
		return nil, err
	}
	if min(start, end) < 0 || max(start, end) >= 1440 || start == end {
		return nil, errorx.InvalidField("window", "起止分钟无效")
	}
	w := &Window{loc: loc, start: start, end: end}
	if len(days) == 0 {
		for i := range w.days {
			w.days[i] = true
		}
	}
	for _, day := range days {
		if day < time.Sunday || day > time.Saturday || w.days[day] {
			return nil, errorx.InvalidField("window.days_of_week", "星期无效或重复")
		}
		w.days[day] = true
	}
	return w, nil
}

// Open 在夏令时回拨时两次相同的当地分钟都按窗口判断。
func (w *Window) Open(at time.Time) bool {
	if w == nil {
		return true
	}
	wall := at.In(w.loc)
	day, minute := wall.Weekday(), wall.Hour()*60+wall.Minute()
	if w.start < w.end {
		return w.days[day] && minute >= w.start && minute < w.end
	}
	return (minute >= w.start && w.days[day]) || (minute < w.end && w.days[(day+6)%7])
}

// NextOpen 按固定偏移区间跳到下一次开启或时区切换点。
// 若春季跳时跨过起点，切换后仍在窗口内就立刻开放，整段跳过则等下个窗口。
func (w *Window) NextOpen(at time.Time) time.Time {
	for !w.Open(at) {
		local := at.In(w.loc)
		day := local.Weekday()
		delta := w.start - local.Hour()*60 - local.Minute()
		for delta <= 0 || !w.days[day] {
			delta += 1440
			day = (day + 1) % 7
		}
		next := at.Add(time.Duration(delta)*time.Minute -
			time.Duration(local.Second())*time.Second - time.Duration(local.Nanosecond()))
		_, stop := local.ZoneBounds()
		if stop.After(at) && stop.Before(next) {
			next = stop
		}
		at = next
	}
	return at.UTC()
}

// NextRun 为数据库任务扫描提供时间下界。有在途时不能因窗口关闭而推迟超时判定。
func (j *Job) NextRun(now time.Time, p Progress) time.Time {
	if j.State == JobFailed || j.State == JobCanceled || j.State == Completed {
		return time.Time{}
	}
	if j.State == Scheduled && now.Before(j.StartAt) {
		return j.StartAt
	}
	if j.State != Running || p.InFlight() > 0 || j.ended(now) {
		return now
	}
	next := j.Window.NextOpen(now)
	if j.ended(next) {
		return j.EndAt
	}
	return next
}

// IdleDelay 计算内存里的空闲退避。状态变化时立即调度并清空上次退避。
func (j *Job) IdleDelay(last State, previous time.Duration, p Progress) time.Duration {
	if j.State != last {
		return 0
	}
	if j.State == Paused {
		return 5 * time.Second
	}
	if p.InFlight() > 0 {
		return 0
	}
	return min(3*time.Second, previous+time.Second)
}
