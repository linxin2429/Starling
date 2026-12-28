package data

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestMetrics(t *testing.T) {
	c := clock.NewFake(time.Unix(1700000000, 0))
	reg := prometheus.NewPedanticRegistry()
	m, err := NewMetrics(reg, c)
	require.NoError(t, err)
	_, err = NewMetrics(reg, c)
	require.Error(t, err)
	_, err = NewMetrics(nil, c)
	require.NoError(t, err)
	m.InitCaller("svc", "method")
	m.InitCaller(authz.UnknownCaller, "method")
	m.InternalCall("svc", "method", authz.CallAllowed)
	m.Operation("svc", biz.CancelSucceeded, 5)
	m.Fired(biz.FireFailed, 2)
	m.FireDelay(t.Context(), time.Second)
	m.IndexError("due")
	m.IndexDegraded(true)
	require.Equal(t, 1., testutil.ToFloat64(m.degraded))
	m.IndexDegraded(false)
	require.Equal(t, 0., testutil.ToFloat64(m.degraded))
	require.Equal(t, 5., testutil.ToFloat64(m.operations.WithLabelValues("svc", "canceled")))
	require.Equal(t, 0., testutil.ToFloat64(m.calls.WithLabelValues(authz.UnknownCaller, "method", authz.CallDenied)))
	require.Equal(t, 2., testutil.ToFloat64(m.fires.WithLabelValues("failed")))
	m.Watermark(1, c.Now())
	m.Pending(1, 10)
	m.Pending(2, 4)
	m.PurgeLag(2, time.Second)
	c.Advance(10 * time.Second)
	m.Watermark(2, c.Now())
	require.Equal(t, 14., m.totalPending())
	require.Equal(t, 10., m.lag(false))
	require.Equal(t, 11., m.lag(true))
	m.Forget(1)
	m.PurgeLag(2, 0)
	require.Equal(t, 4., m.totalPending())
	require.Zero(t, m.lag(false))
	require.Zero(t, m.lag(true))
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 22)
}

func TestCronMetrics(t *testing.T) {
	c := clock.NewFake(time.Unix(1790000000, 0))
	m, err := NewMetrics(prometheus.NewPedanticRegistry(), c)
	require.NoError(t, err)
	m.CronDecision("rule", biz.Latest, "pending")
	m.CronPublish(t.Context(), "rule", biz.FireFailed, time.Second)
	m.CronPublish(t.Context(), "rule", biz.FireDuplicate, time.Second)
	m.CronPublishDuration(t.Context(), time.Millisecond)
	m.CronQuery("GetTimer", "success")
	m.CronSample(4, biz.CronSample{
		Pending: 2, Blocked: 3, FuturePartitions: 2,
		Oldest: new(c.Now().Add(-time.Minute)), Due: new(c.Now().Add(-time.Second)),
	})
	m.CronSample(8, biz.CronSample{Pending: 4, FuturePartitions: 2, Due: new(c.Now().Add(time.Minute))})
	m.CronOrphans(4, 5)
	c.Advance(time.Second)
	require.Equal(t, cronProgress{pending: 6, oldest: 61, lag: 2, blocked: 3, orphans: 5}, m.progress())
	require.Equal(t, 2., testutil.ToFloat64(m.cron.partitions))
	require.Equal(t, 1., testutil.ToFloat64(m.cron.decisions.WithLabelValues("rule", "latest", "pending")))
	require.Equal(t, 1., testutil.ToFloat64(m.cron.publish.WithLabelValues("rule", "failed")))
	require.Equal(t, 1., testutil.ToFloat64(m.cron.queries.WithLabelValues("GetTimer", "success")))
	m.CronInspectionFailed(4, true)
	m.CronInspectionFailed(8, true)
	require.Equal(t, 2., m.progress().inspectionFailed)
	m.CronInspectionFailed(8, false)
	require.Equal(t, 1., m.progress().inspectionFailed)
	m.Forget(4)
	require.Equal(t, cronProgress{pending: 4}, m.progress())
}
