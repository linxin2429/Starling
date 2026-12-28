package biz

import (
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

// Slot 定义当地星期和分钟区间，结束早于起点时跨日。
type Slot struct {
	Weekday, StartMinute, EndMinute int32
}

// Shift 是一轮排班中的一个周期班次。
type Shift struct {
	Slot
	Week    int32
	UserIDs []string
}

// Period 是半开 UTC 区间，空用户集合表示该时段确实无人值守。
type Period struct {
	Start, End time.Time
	UserIDs    []string
}

// Roster 每次发布固定时区版本、轮转起始日期、临时替班与缺岗兜底。
type Roster struct {
	TimeZone, TZDB, AnchorDate string
	Weeks                      int32
	Shifts                     []Shift
	Exceptions                 []Period
	Fallback                   []string
}

// Weekly 是固定时区内的每周静默区间。
type Weekly struct {
	Slot
	TimeZone, TZDB string
}

// Quiet 以生效区间限定一次或周期静默，匹配取并集。
type Quiet struct {
	ID             string
	Revision       int64
	PolicyRevision int64
	PolicyID       string
	DeviceIDs      []string
	Levels         []int32
	Start, End     time.Time
	Weekly         *Weekly
	Reason         string
}

const dayMinutes = 24 * 60

func (s Slot) length() int {
	if s.Weekday < 1 || s.Weekday > 7 || s.StartMinute < 0 || s.StartMinute >= dayMinutes ||
		s.EndMinute < 0 || s.EndMinute > dayMinutes || s.StartMinute == s.EndMinute {
		return 0
	}
	if s.EndMinute > s.StartMinute {
		return int(s.EndMinute - s.StartMinute)
	}
	return int(dayMinutes + s.EndMinute - s.StartMinute)
}

func weekday(t time.Time) int { return (int(t.Weekday()) + 6) % 7 }

func (q Quiet) validate() error {
	if !IsID(q.PolicyID) || q.Reason == "" || !q.End.After(q.Start) || !validIDs(q.DeviceIDs, 1000) {
		return ErrSchedule
	}
	for i, v := range q.Levels {
		if v < 1 || v > 5 || slices.Contains(q.Levels[:i], v) {
			return ErrSchedule
		}
	}
	if q.Weekly == nil {
		if q.End.Sub(q.Start) > 30*24*time.Hour {
			return ErrSchedule
		}
		return nil
	}
	if q.Weekly.length() == 0 || q.End.Sub(q.Start) > 90*24*time.Hour {
		return ErrSchedule
	}
	if _, err := cronexpr.Location(q.Weekly.TimeZone, q.Weekly.TZDB); err != nil {
		return ErrSchedule.WithCause(err)
	}
	return nil
}

// Matches 仅在生效窗口内检查指定设备和等级，半开边界防止重复判定。
func (q Quiet) Matches(now time.Time, policyID, deviceID string, level int32) (bool, error) {
	if q.PolicyID != policyID || now.Before(q.Start) || !now.Before(q.End) ||
		len(q.DeviceIDs) > 0 && !slices.Contains(q.DeviceIDs, deviceID) ||
		len(q.Levels) > 0 && !slices.Contains(q.Levels, level) {
		return false, nil
	}
	if q.Weekly == nil {
		return true, nil
	}
	loc, err := cronexpr.Location(q.Weekly.TimeZone, q.Weekly.TZDB)
	if err != nil {
		return false, ErrSchedule.WithCause(err)
	}
	local := now.In(loc)
	start := (int(q.Weekly.Weekday)-1)*dayMinutes + int(q.Weekly.StartMinute)
	index := weekday(local)*dayMinutes + local.Hour()*60 + local.Minute()
	return (index-start+7*dayMinutes)%(7*dayMinutes) < q.Weekly.length(), nil
}

// Calendar 编译成当地轮转分钟的查表索引。UTC 投影让回拨的两个同名分钟映射到相同的班次。
type Calendar struct {
	loc        *time.Location
	first      time.Time
	minutes    []int
	rosters    [][]string
	exceptions []Period
	fallback   []string
}

func sortedIDs(ids []string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return slices.Compact(out)
}

// Users 返回班表中所有不同用户，用于发布前分批核实成员身份。
func (r Roster) Users() []string {
	all := slices.Clone(r.Fallback)
	for _, s := range r.Shifts {
		all = append(all, s.UserIDs...)
	}
	for _, p := range r.Exceptions {
		all = append(all, p.UserIDs...)
	}
	return sortedIDs(all)
}

// Compile 在发布前检查全部轮转与替班区间；同层交叠一律拒绝。
func (r Roster) Compile() (*Calendar, error) {
	loc, err := cronexpr.Location(r.TimeZone, r.TZDB)
	if err != nil {
		return nil, ErrSchedule.WithCause(err)
	}
	first, err := time.Parse(time.DateOnly, r.AnchorDate)
	if err != nil || r.Weeks < 1 || r.Weeks > 8 || len(r.Shifts) > 128 || len(r.Exceptions) > 128 {
		return nil, ErrSchedule
	}
	if !validIDs(r.Fallback, 500) || len(r.Users()) > 500 {
		return nil, ErrSchedule
	}
	c := &Calendar{
		loc: loc, first: first, minutes: make([]int, dayMinutes*7*int(r.Weeks)),
		exceptions: slices.Clone(r.Exceptions), fallback: sortedIDs(r.Fallback),
	}
	for _, s := range r.Shifts {
		if s.Week < 1 || s.Week > r.Weeks || !c.addShift(s) {
			return nil, ErrSchedule
		}
	}
	if err := c.validateExceptions(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Calendar) validateExceptions() error {
	slices.SortFunc(c.exceptions, func(a, b Period) int { return a.Start.Compare(b.Start) })
	for i, p := range c.exceptions {
		if !p.Start.Before(p.End) || i > 0 && p.Start.Before(c.exceptions[i-1].End) || !validIDs(p.UserIDs, 500) {
			return ErrSchedule
		}
		c.exceptions[i].UserIDs = sortedIDs(p.UserIDs)
	}
	return nil
}

func (c *Calendar) addShift(s Shift) bool {
	if s.length() == 0 || len(s.UserIDs) == 0 || !validIDs(s.UserIDs, 500) {
		return false
	}
	c.rosters = append(c.rosters, sortedIDs(s.UserIDs))
	offset := (int(s.Weekday) - 1 - weekday(c.first) + 7) % 7
	first := (int(s.Week-1)*7+offset)*dayMinutes + int(s.StartMinute)
	for i := range s.length() {
		k := (first + i) % len(c.minutes)
		if c.minutes[k] != 0 {
			return false
		}
		c.minutes[k] = len(c.rosters)
	}
	return true
}

// At 按真实发生时刻、临时替班、常规轮班、兜底的顺序返回只读用户列表。
func (c *Calendar) At(at time.Time) []string {
	i, _ := slices.BinarySearchFunc(c.exceptions, at, func(p Period, t time.Time) int {
		if !p.End.After(t) {
			return -1
		}
		return 1
	})
	if i < len(c.exceptions) && !at.Before(c.exceptions[i].Start) {
		return c.exceptions[i].UserIDs
	}
	local := at.In(c.loc)
	d := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	if d.Before(c.first) {
		return c.fallback
	}
	days := (d.Unix() - c.first.Unix()) / 86400
	index := (days*dayMinutes + int64(local.Hour()*60+local.Minute())) % int64(len(c.minutes))
	if j := c.minutes[index]; j != 0 {
		return c.rosters[j-1]
	}
	return c.fallback
}

// Preview 按真实 UTC 分钟和精确的替班端点生成连续区间，不跨越夏令时跳变猜测本地时间。
func (c *Calendar) Preview(now, start, end time.Time) ([]Period, error) {
	if start.Before(now) || !end.After(start) || end.Sub(now) > 14*24*time.Hour {
		return nil, ErrSchedule
	}
	bounds := make([]time.Time, 0, 2*len(c.exceptions)+1)
	for _, p := range c.exceptions {
		for _, t := range []time.Time{p.Start, p.End} {
			if t.After(start) && t.Before(end) {
				bounds = append(bounds, t)
			}
		}
	}
	bounds = append(bounds, end)
	result := make([]Period, 0, 32)
	for i, t := 0, start; t.Before(end); {
		next := t.Truncate(time.Minute).Add(time.Minute)
		if !next.Before(bounds[i]) {
			next = bounds[i]
			i++
		}
		users := c.At(t)
		if n := len(result); n != 0 && slices.Equal(users, result[n-1].UserIDs) {
			result[n-1].End = next
		} else {
			result = append(result, Period{Start: t, End: next, UserIDs: users})
		}
		t = next
	}
	return result, nil
}

func validIDs(ids []string, limit int) bool {
	if len(ids) > limit {
		return false
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if seen[id] || !IsID(id) {
			return false
		}
		seen[id] = true
	}
	return true
}
