package biz

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCalendarClockChanges(t *testing.T) {
	utc := func(raw string) time.Time {
		if raw == "" {
			return time.Time{}
		}
		at, err := time.Parse(time.RFC3339Nano, raw)
		require.NoError(t, err)
		return at
	}
	window := func(zone string, day, start, end int32) Schedule {
		return Schedule{Zone: zone, Windows: []Window{{Day: day, Start: start, End: end}}}
	}
	const ny = "America/New_York"
	for _, tc := range []struct {
		name, start, want     string
		hours                 int
		route, contact, quiet Schedule
	}{
		{"无限制当前秒", "2026-02-01T12:00:01.02Z", "2026-02-01T12:00:01.02Z", 1, Schedule{}, Schedule{}, Schedule{}},
		{
			"跨周午夜", "2026-02-01T23:30:03Z", "2026-02-02T00:10:00Z", 2,
			window("UTC", 7, 1380, 30), window("UTC", 1, 5, 30), window("UTC", 7, 1410, 10),
		},
		{"禁止春季不存在的分钟", "2026-03-08T06:55:00Z", "", 3, window(ny, 7, 120, 180), Schedule{}, Schedule{}},
		{
			"秋季重复分钟均静默", "2026-11-01T05:03:00Z", "2026-11-01T07:00:00Z", 3,
			Schedule{},
			Schedule{},
			window(ny, 7, 60, 120),
		},
		{"截止边界不可发", "2026-02-01T12:00:00Z", "", 1, window("UTC", 7, 780, 840), Schedule{}, Schedule{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := utc(tc.start)
			for _, s := range []Schedule{tc.route, tc.contact, tc.quiet} {
				require.NoError(t, s.validate())
			}
			got, err := FirstAllowed(start, start.Add(time.Duration(tc.hours)*time.Hour),
				tc.route, tc.contact, tc.quiet)
			require.NoError(t, err)
			require.Equal(t, utc(tc.want), got)
		})
	}
	for _, s := range []Schedule{
		window("UTC", 1, 0, 0), window("UTC", 0, 1, 20), window("", 1, 1440, 1),
		window("", 2, 0, 1441), window("", 1, -1, 0), window("bad zone", 1, 1, 2),
		{Windows: make([]Window, 15)},
	} {
		require.Error(t, s.validate())
	}
	at := utc("2026-12-31T00:00:00Z")
	_, err := FirstAllowed(at, at.Add(25*time.Hour), Schedule{}, Schedule{}, Schedule{})
	require.Error(t, err)
	_, err = FirstAllowed(at, at.Add(time.Hour), Schedule{}, Schedule{}, Schedule{Zone: "bad"})
	require.Error(t, err)
}
