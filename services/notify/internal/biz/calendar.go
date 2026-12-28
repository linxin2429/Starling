package biz

import (
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Window 按本地星期（1=周一）和分钟定义一个左闭右开的自然周时间段。
type Window struct {
	Day, Start, End int32
}

// Schedule 对应允许时段或个人静默时段，空表不限制。
type Schedule struct {
	Zone    string
	Windows []Window
}

func location(zone string) (*time.Location, error) {
	if zone == "" || zone == "UTC" {
		return time.UTC, nil
	}
	loc, err := cronexpr.Location(zone, cronexpr.Version)
	if err != nil {
		return nil, errorx.InvalidField("time_zone", "时区未登记")
	}
	return loc, nil
}

func (s Schedule) validate() error {
	if len(s.Windows) > 14 {
		return errorx.InvalidField("windows", "一周最多 14 段")
	}
	for i, w := range s.Windows {
		if w.Day < 1 || w.Day > 7 || w.Start < 0 || w.Start >= 1440 || w.End < 0 ||
			w.End > 1440 || w.Start == w.End {
			return errorx.InvalidField(fmt.Sprintf("windows[%d]", i), "无效时段")
		}
	}
	_, err := location(s.Zone)
	return err
}

// contains 直接投影自 UTC 的候选时刻。秋季重复分钟的两个时刻都受同一时段约束。
func (s Schedule) contains(at time.Time) bool {
	day := (int(at.Weekday())+6)%7 + 1
	m := at.Hour()*60 + at.Minute()
	return slices.ContainsFunc(s.Windows, func(w Window) bool {
		if w.End > w.Start {
			return day == int(w.Day) && m >= int(w.Start) && m < int(w.End)
		}
		return day == int(w.Day) && m >= int(w.Start) || day == int(w.Day)%7+1 && m < int(w.End)
	})
}

// FirstAllowed 将路由、联系人允许时段与个人免打扰取交集。超过发送截止返回零时刻。
func FirstAllowed(now, expires time.Time, route, contact, quiet Schedule) (time.Time, error) {
	var zones [3]*time.Location
	for i, s := range []Schedule{route, contact, quiet} {
		l, err := location(s.Zone)
		if err != nil {
			return time.Time{}, err
		}
		zones[i] = l
	}
	if now.Add(24 * time.Hour).Before(expires) {
		return time.Time{}, errorx.InvalidField("expire_time", "发送期限不能超过 24 小时")
	}
	for at := now.UTC(); at.Before(expires); at = at.Truncate(time.Minute).Add(time.Minute) {
		if len(route.Windows) > 0 && !route.contains(at.In(zones[0])) {
			continue
		}
		if len(contact.Windows) > 0 && !contact.contains(at.In(zones[1])) {
			continue
		}
		if !quiet.contains(at.In(zones[2])) {
			return at, nil
		}
	}
	return time.Time{}, nil
}
