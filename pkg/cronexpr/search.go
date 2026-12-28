package cronexpr

import (
	"errors"
	"math/bits"
	"time"
)

// ErrRange 表示输入越出 Timestamp 范围，或有界搜索未能找到匹配时刻。
var ErrRange = errors.New("cronexpr: 超出日历搜索范围")

// AtOrAfter 返回不早于 t 的第一个计划时刻，统一用 UTC 表示。
func (s *Schedule) AtOrAfter(t time.Time) (time.Time, error) {
	return s.search(t.UTC(), forward)
}

// Next 返回严格晚于 t 的第一个计划时刻，统一用 UTC 表示。
func (s *Schedule) Next(t time.Time) (time.Time, error) {
	if !valid(t.UTC()) {
		return time.Time{}, ErrRange
	}
	return s.search(t.UTC().Add(time.Nanosecond), forward)
}

// AtOrBefore 返回不晚于 t 的最后一个计划时刻。回拨区间只有第一次映射有效。
func (s *Schedule) AtOrBefore(t time.Time) (time.Time, error) {
	return s.search(t.UTC(), backward)
}

// UTCOffset 返回当前日历在指定绝对时刻的本地 UTC 偏移秒数。
func (s *Schedule) UTCOffset(t time.Time) int {
	_, offset := t.In(s.loc).Zone()
	return offset
}

func valid(t time.Time) bool { return t.Year() >= 1 && t.Year() <= 9999 }

type direction int

const (
	forward  direction = 1
	backward direction = -1
)

func (dir direction) past(at, limit time.Time) bool {
	return at.Compare(limit) == int(dir)
}

// search 按 UTC 偏移恒定的区间遍历。每个区间内以同偏移投影到公历，跳过不存在的本地时刻。
// 回拨后的候选另核对首次映射，反向搜索也从 UTC 边界进入上一段，避免漏掉前一段末尾。
func (s *Schedule) search(at time.Time, dir direction) (time.Time, error) {
	if !valid(at) {
		return time.Time{}, ErrRange
	}
	end := at.AddDate(8*int(dir), 0, 2*int(dir))
	// 最多八年加两日，覆盖跨非闰世纪的闰日。另给历史整日回拨留足重复分钟预算。
	for range 8192 {
		if dir.past(at, end) || !valid(at) {
			break
		}
		fence, more := s.fence(at, end, dir)
		offset := time.Duration(s.UTCOffset(at)) * time.Second
		wall, ok := s.seek(at.Add(offset), fence.Add(offset), dir)
		if ok {
			u := wall.Add(-offset)
			if !valid(u) {
				break
			}
			if s.firstMapping(wall, u) {
				return u, nil
			}
			at = u.Add(time.Duration(dir))
			continue
		}
		if !more {
			break
		}
		at = fence.Add(time.Duration(dir))
	}
	return time.Time{}, ErrRange
}

// fence 将边界化为闭区间，游标每轮至少移动一纳秒。
func (s *Schedule) fence(at, end time.Time, dir direction) (time.Time, bool) {
	start, stop := at.In(s.loc).ZoneBounds()
	if dir == forward && !stop.IsZero() && stop.After(at) && !stop.After(end) {
		return stop.UTC().Add(-time.Nanosecond), true
	}
	if dir == backward && !start.IsZero() && !start.After(at) && start.After(end) {
		return start.UTC(), true
	}
	return end, false
}

// firstMapping 对候选之前的每段恒定偏移做一次反算。清单内偏移绝对值均小于 24 小时，
// 所以候选 UTC 一定落在本地分量编码而成的 wall 前后各 24 小时内。
func (s *Schedule) firstMapping(wall, u time.Time) bool {
	if s.loc == time.UTC {
		return true
	}
	for p := wall.Add(-24 * time.Hour); p.Before(u); {
		_, stop := p.In(s.loc).ZoneBounds()
		candidate := wall.Add(-time.Duration(s.UTCOffset(p)) * time.Second)
		if !candidate.Before(p) && candidate.Before(u) && (stop.IsZero() || candidate.Before(stop)) {
			return false
		}
		if stop.IsZero() {
			break
		}
		if !stop.After(p) {
			return false
		}
		p = stop.UTC()
	}
	return true
}

func (dir direction) pick(set mask, bound int) (int, bool) {
	if dir == backward {
		value := uint64(set) & ((1 << (bound + 1)) - 1)
		return bits.Len64(value) - 1, value != 0
	}
	value := uint64(set) >> bound
	return bound + bits.TrailingZeros64(value), value != 0
}

// seek 的输入是按 UTC 编码的公历分量，跨越不存在的日期时跳到目标月的实际边界。
func (s *Schedule) seek(start, end time.Time, dir direction) (time.Time, bool) {
	at := start.Truncate(time.Minute)
	if dir == forward && at.Before(start) {
		at = at.Add(time.Minute)
	}
	for !dir.past(at, end) {
		y, m, d := at.Date()
		if !s.months.has(int(m)) {
			at = s.monthEdge(y, m, dir)
			continue
		}
		day := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
		if s.days.has(d) && s.weekdays.has(int(at.Weekday())) {
			if candidate, ok := s.onDay(day, at, dir); ok {
				return candidate, !dir.past(candidate, end)
			}
		}
		// 位集给出本月下一候选日，闰日与月末禁止经 time.Date 顺延为另一日期。
		next, ok := dir.pick(s.days, d+int(dir))
		if !ok || next > time.Date(y, m+1, 0, 0, 0, 0, 0, time.UTC).Day() {
			at = s.monthEdge(y, m, dir)
			continue
		}
		at = time.Date(y, m, next, 0, 0, 0, 0, time.UTC)
		if dir == backward {
			at = at.Add(24*time.Hour - time.Minute)
		}
	}
	return time.Time{}, false
}

func (s *Schedule) monthEdge(year int, month time.Month, dir direction) time.Time {
	m, ok := dir.pick(s.months, int(month)+int(dir))
	if !ok {
		year += int(dir)
		m, _ = dir.pick(s.months, dir.edge(12))
	}
	if dir == backward {
		return time.Date(year, time.Month(m)+1, 1, 0, 0, 0, 0, time.UTC).Add(-time.Minute)
	}
	return time.Date(year, time.Month(m), 1, 0, 0, 0, 0, time.UTC)
}

func (dir direction) edge(maximum int) int {
	if dir == backward {
		return maximum
	}
	return 0
}

func (s *Schedule) onDay(day, at time.Time, dir direction) (time.Time, bool) {
	hour, ok := dir.pick(s.hours, at.Hour())
	if !ok {
		return time.Time{}, false
	}
	bound := dir.edge(59)
	if hour == at.Hour() {
		bound = at.Minute()
	}
	minute, ok := dir.pick(s.minutes, bound)
	if !ok {
		if hour == 0 && dir == backward {
			return time.Time{}, false
		}
		hour, ok = dir.pick(s.hours, hour+int(dir))
		if !ok {
			return time.Time{}, false
		}
		minute, _ = dir.pick(s.minutes, dir.edge(59))
	}
	return day.Add(time.Duration(hour*60+minute) * time.Minute), true
}
