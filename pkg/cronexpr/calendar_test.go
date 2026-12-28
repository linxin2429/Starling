package cronexpr

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func instant(t *testing.T, text string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func compile(t *testing.T, spec, name string) *Schedule {
	t.Helper()
	version := Version
	if name == "UTC" {
		version = ""
	}
	s, err := Parse(spec, name, version)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCalendarVectors(t *testing.T) {
	tests := []struct {
		spec, zone, start, next, prev string
	}{
		{"30 2 * * *", "America/New_York", "2026-03-08T00:00:00Z", "2026-03-09T06:30:00Z", "2026-03-07T07:30:00Z"},
		{"30 1 * * *", "America/New_York", "2026-11-01T05:45:00Z", "2026-11-02T06:30:00Z", "2026-11-01T05:30:00Z"},
		{"30 1 * * *", "America/New_York", "2026-11-01T06:10:00Z", "2026-11-02T06:30:00Z", "2026-11-01T05:30:00Z"},
		{"* * * * *", "America/New_York", "2026-11-01T06:00:00Z", "2026-11-01T07:00:00Z", "2026-11-01T05:59:00Z"},
		{"45 1 * * *", "Australia/Lord_Howe", "2026-04-04T15:15:00Z", "2026-04-05T15:15:00Z", "2026-04-04T14:45:00Z"},
		{"0 12 * * *", "Pacific/Apia", "2011-12-30T00:00:00Z", "2011-12-30T22:00:00Z", "2011-12-29T22:00:00Z"},
		{"0 0 * * *", "Asia/Kathmandu", "2026-12-26T18:14:00Z", "2026-12-26T18:15:00Z", "2026-12-25T18:15:00Z"},
		{"0 2 29 2 *", "UTC", "2096-02-29T02:00:00.000001Z", "2104-02-29T02:00:00Z", "2096-02-29T02:00:00Z"},
		{"0 2 29 2 *", "UTC", "2104-02-29T01:59:59Z", "2104-02-29T02:00:00Z", "2096-02-29T02:00:00Z"},
		{"0 0 31 * *", "UTC", "2026-04-01T00:00:00Z", "2026-05-31T00:00:00Z", "2026-03-31T00:00:00Z"},
		{"15 1,23 * * 0", "UTC", "2026-12-27T06:00:00Z", "2026-12-27T23:15:00Z", "2026-12-27T01:15:00Z"},
		{"5-20/5 8-12 * * *", "UTC", "2026-06-01T10:05:01Z", "2026-06-01T10:10:00Z", "2026-06-01T10:05:00Z"},
		{"*/2 0 * * *", "UTC", "2026-01-02T00:58:00Z", "2026-01-02T00:58:00Z", "2026-01-02T00:58:00Z"},
		{"*/60 * * */3 *", "UTC", "2026-09-01T01:02:00Z", "2026-10-01T00:00:00Z", "2026-07-31T23:00:00Z"},
	}
	for _, tt := range tests {
		s := compile(t, tt.spec, tt.zone)
		start := instant(t, tt.start)
		for _, v := range []struct {
			want string
			get  func(time.Time) (time.Time, error)
		}{
			{tt.next, s.AtOrAfter}, {tt.prev, s.AtOrBefore},
		} {
			point, err := v.get(start)
			if err != nil || !point.Equal(instant(t, v.want)) || point.Location() != time.UTC {
				t.Errorf("%+v: got %v (%v), want %s", tt, point, err, v.want)
			}
			inclusive, err := s.AtOrAfter(point)
			if err != nil || !inclusive.Equal(point) {
				t.Errorf("%+v: 起点本身应可选，得到 %v (%v)", tt, inclusive, err)
			}
			after, err := s.Next(point)
			if err != nil || !after.After(point) {
				t.Errorf("%+v: 后继未前进 %v (%v)", tt, after, err)
			}
			before, err := s.AtOrBefore(after.Add(-time.Nanosecond))
			if err != nil || !before.Equal(point) {
				t.Errorf("%+v: %v 的前驱为 %v (%v)，应为 %v", tt, after, before, err, point)
			}
		}
	}
}

func TestCalendarInvalid(t *testing.T) {
	for _, spec := range []string{
		"", "* * * * * *", "*/0 * * * *", "*/-1 * * * *", "* * *  * *", "* * 1 * 2", "* * */1 * */2",
		"* * * * 7", "* * * * 1,1", "5,1-5 * * * *", "*,1 * * * *", "9-2 * * * *", "2/1 * * * *",
		"60 * * * *", "1，3 * * * *", "* 24 * * *", "1,/3 * * * *", "5/ * * * *", "1-3/2,3 * * * *",
		"* * * 0 *", "0 2 31 4 *", "0 0 30 2 *", "1 * * * +1", "1 * * * -0", "1 * * * MON", "0 * * * L",
		"0 2 29 */13 *", "* * * * 0-6/8", "TZ=UTC * * * * *", "@reboot", "* * * * ", "1\t* * * *",
		strings.Repeat("0", 121) + " * * * *",
	} {
		if _, err := Parse(spec, "UTC", ""); !errors.Is(err, ErrExpression) {
			t.Errorf("应拒绝 %q，引发 %v", spec, err)
		}
	}
	for _, tt := range [][2]string{
		{"UTC", Version},
		{"Local", Version},
		{"../Africa/Nairobi", Version},
		{"/etc/localtime", Version},
		{"CST", Version},
		{"Asia/Shanghai", ""},
		{"Asia/shanghai", Version},
		{"Asia/Tokyo", "1990a"},
		{"Etc/GMT-2", Version},
		{"", Version},
		{strings.Repeat("a", 65), Version},
	} {
		if _, err := Parse("* * * * *", tt[0], tt[1]); !errors.Is(err, ErrZone) {
			t.Errorf("应拒绝 %v，引发 %v", tt, err)
		}
	}
	s := compile(t, "1 0 * * *", "UTC")
	for _, bad := range []time.Time{
		instant(t, "0001-01-01T00:00:00Z").Add(-time.Nanosecond),
		instant(t, "9999-12-31T23:59:59Z").Add(time.Second),
	} {
		if _, err := s.Next(bad); !errors.Is(err, ErrRange) {
			t.Errorf("Next(%v) 应拒绝", bad)
		}
		if _, err := s.AtOrBefore(bad); !errors.Is(err, ErrRange) {
			t.Errorf("AtOrBefore(%v) 应拒绝", bad)
		}
	}
	if _, err := s.AtOrAfter(instant(t, "9999-12-31T00:01:01Z")); !errors.Is(err, ErrRange) {
		t.Errorf("未来越界错误 %v", err)
	}
	if _, err := s.AtOrBefore(time.Time{}); !errors.Is(err, ErrRange) {
		t.Errorf("历史越界错误 %v", err)
	}
}

func TestZoneManifest(t *testing.T) {
	c, err := DefaultCatalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(c.zones) < 450 {
		t.Fatalf("清单异常，仅有 %d 个区域", len(c.zones))
	}
	for name, loc := range c.zones {
		at := instant(t, "0001-01-02T00:00:00Z")
		for at.Year() < 2200 {
			_, offset := at.In(loc).Zone()
			_, end := at.In(loc).ZoneBounds()
			if offset <= -86400 || offset >= 86400 || (!end.IsZero() && !end.After(at)) {
				t.Fatalf("%s %v 偏移或区间错误，offset=%d end=%v", name, at, offset, end)
			}
			if end.IsZero() {
				break
			}
			at = end.UTC()
		}
	}
	loc, err := Location("UTC", "UTC")
	if err != nil || loc != time.UTC {
		t.Errorf("UTC 时区错误 %v (%v)", loc, err)
	}
	for _, data := range []string{"not-a-tz-file", encodedZones[:150]} {
		if _, err := loadZones(data); err == nil {
			t.Error("接受损坏的时区包")
		}
	}
}

// TestMinuteReference 对照逐 UTC 分钟枚举的慢实现，不依赖 ZoneBounds 搜索。
func TestMinuteReference(t *testing.T) {
	for _, pair := range [][2]string{
		{"America/New_York", "2026-11-01T00:00:00Z"},
		{"Australia/Lord_Howe", "2026-04-04T12:00:00Z"},
		{"Pacific/Apia", "2011-12-30T00:00:00Z"},
		{"Europe/London", "2026-03-29T00:00:00Z"},
		{"Asia/Kathmandu", "2026-12-26T16:45:00Z"},
	} {
		s := compile(t, "3,7-59/5 0-4,8,15-23 * * *", pair[0])
		start := instant(t, pair[1])
		seen := map[string]bool{}
		var last time.Time
		for i := -48 * 60; i <= 48*60; i++ {
			utc := start.Add(time.Duration(i) * time.Minute)
			local := utc.In(s.loc)
			h, m := local.Hour(), local.Minute()
			if (h > 4 && h != 8 && h < 15) || (m != 3 && (m < 7 || (m-7)%5 != 0)) {
				continue
			}
			stamp := local.Format("2006-01-02T15:04")
			if seen[stamp] {
				continue
			}
			seen[stamp] = true
			if !last.IsZero() {
				point, err := s.Next(last)
				if err != nil || !point.Equal(utc) {
					t.Fatalf("%s: Next(%v)=%v,%v want %v", pair[0], last, point, err, utc)
				}
				point, err = s.AtOrBefore(utc.Add(-time.Nanosecond))
				if err != nil || !point.Equal(last) {
					t.Fatalf("%s: previous(%v)=%v,%v want %v", pair[0], utc, point, err, last)
				}
			}
			last = utc
		}
	}
}

// FuzzParse 检查任意表达式、地区和时刻不产生重复或倒退的计划点。
func FuzzParse(f *testing.F) {
	f.Add("*/10 4-12/2 * * 1-5", "Asia/Shanghai", Version, int64(1793505600))
	f.Add("0 0 29 2 *", "UTC", "UTC", int64(4102444800))
	f.Add("1 * * * *", "America/New_York", Version, int64(1793505600))
	f.Add("1,1 * * */ *", "../", "", int64(-20))
	f.Fuzz(func(t *testing.T, expression, zone, version string, seconds int64) {
		s, err := Parse(expression, zone, version)
		if err != nil {
			return
		}
		after := time.Unix(seconds, 0).UTC()
		got, err := s.Next(after)
		if err != nil {
			return
		}
		before, err := s.AtOrBefore(got)
		if err != nil || !got.After(after) || !before.Equal(got) {
			t.Fatalf("后继或反向查找不一致 %v → %v → %v, %v", after, got, before, err)
		}
	})
}
