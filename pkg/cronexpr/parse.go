// Package cronexpr 解析有界的五段分钟日历。调度、规则预检与试跑共用同一时区清单和搜索语义。
package cronexpr

import (
	"errors"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"time"
)

// ErrExpression 表示日历语法无效，或指定的月与日永远无法匹配。
var ErrExpression = errors.New("cronexpr: 日历表达式无效")

// Schedule 是编译完成的只读日历，可在多个计算任务中共享。
type Schedule struct {
	minutes, hours, days, months, weekdays mask
	loc                                    *time.Location
}

type mask uint64

func (m mask) has(n int) bool { return m&(1<<n) != 0 }

// Parse 使用随构建发布的时区清单编译表达式。
func Parse(expression, timeZone, tzdbVersion string) (*Schedule, error) {
	c, err := DefaultCatalog()
	if err != nil {
		return nil, err
	}
	return c.Parse(expression, timeZone, tzdbVersion)
}

// Parse 严格校验五段值、步长、重叠与日周互斥。日和周至少有一个为字面星号。
func (c *Catalog) Parse(expression, timeZone, tzdbVersion string) (*Schedule, error) {
	loc, err := c.Location(timeZone, tzdbVersion)
	if err != nil {
		return nil, err
	}
	if len(expression) > 128 {
		return nil, ErrExpression
	}
	parts := strings.Split(expression, " ")
	if len(parts) != 5 || (parts[2] != "*" && parts[4] != "*") {
		return nil, ErrExpression
	}
	s := &Schedule{loc: loc}
	fields := [...]struct {
		target *mask
		lo, hi int
	}{
		{&s.minutes, 0, 59},
		{&s.hours, 0, 23},
		{&s.days, 1, 31},
		{&s.months, 1, 12},
		{&s.weekdays, 0, 6},
	}
	for i, field := range fields {
		m, ok := parseField(parts[i], field.lo, field.hi)
		if !ok {
			return nil, fmt.Errorf("%w（第 %d 段）", ErrExpression, i+1)
		}
		*field.target = m
	}
	// 闰年月份能容纳的最大天数也不足时，此表达式在任意年份都无解。
	firstDay := bits.TrailingZeros64(uint64(s.days))
	for month := time.January; month <= time.December; month++ {
		if s.months.has(int(month)) && firstDay <= time.Date(2000, month+1, 0, 0, 0, 0, 0, time.UTC).Day() {
			return s, nil
		}
	}
	return nil, ErrExpression
}

func parseField(field string, lo, hi int) (mask, bool) {
	var m mask
	for item := range strings.SplitSeq(field, ",") {
		base, stride, stepped := strings.Cut(item, "/")
		step := 1
		if stepped {
			var ok bool
			step, ok = number(stride, 1, hi-lo+1)
			if !ok {
				return 0, false
			}
		}
		start, end := lo, hi
		switch {
		case base != "*":
			var ok bool
			start, end, ok = bounds(base, stepped, lo, hi)
			if !ok {
				return 0, false
			}
		case field != item:
			return 0, false
		}
		for n := start; n <= end; n += step {
			if m.has(n) {
				return 0, false
			}
			m |= 1 << n
		}
	}
	return m, m != 0
}

func bounds(base string, stepped bool, lo, hi int) (int, int, bool) {
	a, b, interval := strings.Cut(base, "-")
	start, valid := number(a, lo, hi)
	if !valid || !interval {
		return start, start, valid && !stepped
	}
	end, ok := number(b, start, hi)
	return start, end, ok
}

func number(input string, lo, hi int) (int, bool) {
	if input == "" || input[0] < '0' || input[0] > '9' {
		return 0, false
	}
	n, err := strconv.Atoi(input)
	return n, err == nil && n >= lo && n <= hi
}
