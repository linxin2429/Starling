package telemetry

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestInitialCounters(t *testing.T) {
	r := prometheus.NewPedanticRegistry()
	m := New(r)
	_, err := r.Gather()
	require.NoError(t, err)
	require.Equal(t, 16, testutil.CollectAndCount(m.Connects))
	require.Equal(t, 3, testutil.CollectAndCount(m.SecurityReports))
	m.SecurityReport("retry")
	require.InDelta(t, 1, testutil.ToFloat64(m.SecurityReports.WithLabelValues("retry")), 0)
	require.Equal(t, 3*8, testutil.CollectAndCount(m.Uplink))
	require.Equal(t, 2, testutil.CollectAndCount(m.Reloads))
	require.Zero(t, testutil.CollectAndCount(m.CRLAge), "没有证书会话时 CRL 指标不能报告零秒")
}

func TestFailuresAreLimitedByReason(t *testing.T) {
	var buf bytes.Buffer
	clk := clock.NewFake(time.Unix(1700000000, 0))
	logger := NewLogger(slog.New(slog.NewJSONHandler(&buf, nil)), clk)
	report := func(key string) { logger.Failure(t.Context(), key, errors.New("unavailable")) }
	report("device")
	report("pki")
	clk.Advance(10*time.Second - time.Nanosecond)
	report("device")
	require.Equal(t, 2, strings.Count(buf.String(), "\n"))
	clk.Advance(time.Nanosecond)
	report("device")
	require.Equal(t, 3, strings.Count(buf.String(), "\n"))
}
