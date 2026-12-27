package push

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAcceptance(t *testing.T) {
	r := report{Mode: "control", Pages: 10000, Samples: 10, Refreshes: 1, EndToEndMS: 100, DeliveryMS: 20, Property: 1, Status: 1, Command: 1}
	dir := t.TempDir()
	require.Error(t, (&report{Mode: "../outside"}).persist(dir))
	_, err := controlReport(dir)
	require.Error(t, err)
	require.NoError(t, r.persist(dir))
	control, err := controlReport(dir)
	require.NoError(t, err)
	require.Equal(t, r, *control)
	for _, bad := range []func(*report){
		func(v *report) { v.Samples = 0 },
		func(v *report) { v.Missing = 1 },
		func(v *report) { v.Mode = "overload"; v.UpstreamDropped = 1; v.Missing = 1 },
		func(v *report) { v.PeakResident = 2 << 30 },
		func(v *report) { v.Expired = 1 },
		func(v *report) { v.EndToEndMS = 1500 },
		func(v *report) { v.DeliveryMS = 200 },
		func(v *report) { v.Mode = "slow" },
		func(v *report) { v.Mode = "rolling" },
		func(v *report) { v.Mode = "revoke" },
		func(v *report) { v.Mode = "adapter"; v.UpstreamDropped = 1 },
		func(v *report) { v.Mode = "overload" },
		func(v *report) { v.Mode = "overload"; v.UpstreamDropped = 1; v.EndToEndMS = 1501 },
	} {
		v := r
		bad(&v)
		require.Error(t, v.accept(control))
	}
	// 停止 device 时，恢复后才送出的积压没有平台时间，该场景不判定时延。
	paused := report{Mode: "device", Pages: 10000, Samples: 10, Missing: 5, Refreshes: 1}
	require.NoError(t, paused.accept(nil))
	r.Mode = "slow"
	r.SlowCloses = 900
	r.SlowNotices = 100
	require.Error(t, r.accept(nil))
	require.NoError(t, r.accept(control))
	r.DeliveryMS += 50
	require.Error(t, r.accept(control))
}

func TestMonitoringQueries(t *testing.T) {
	start := time.Unix(1800000000, 0)
	end := start.Add(time.Minute)
	var result report
	calls := 0
	query := metricsQuery(func(_ context.Context, q string, at time.Time) (float64, error) {
		calls++
		require.Equal(t, end, at)
		require.Contains(t, q, "[60000ms]")
		if strings.Contains(q, "closes_total") {
			require.Contains(t, q, "max_over_time")
		}
		return float64(calls), nil
	})
	require.NoError(t, query.measure(t.Context(), start, end, &result))
	require.Equal(t, 6, calls)
	require.Equal(t, 1.0, result.DeliveryMS)
	require.Equal(t, 5.0, result.Expired)
	missing := metricsQuery(func(context.Context, string, time.Time) (float64, error) {
		return 0, errors.New("缺失监控指标")
	})
	require.ErrorContains(t, missing.measure(t.Context(), start, end, &result), "缺失监控指标")
}
