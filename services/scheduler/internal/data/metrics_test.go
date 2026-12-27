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
	require.Len(t, families, 9)
}
