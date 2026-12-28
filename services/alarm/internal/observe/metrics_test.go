package observe

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommittedFacts(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := New(reg)
	ctx := t.Context()
	for _, tc := range []struct {
		result string
		d      time.Duration
	}{
		{"accepted", time.Second},
		{"buffered", time.Second - time.Millisecond},
		{"accepted", time.Second + 1},
		{"error", 0},
		{"duplicate", 0},
		{"conflict", 0},
	} {
		m.Signal(ctx, "raise", tc.result, tc.d)
	}
	m.Pending("gap", -time.Second)
	m.CounterLock(ctx, "wait", 5*time.Millisecond)
	m.Change(ctx, "raise", 5)
	m.Decision(ctx, "dispatch", "parent")
	m.Timer(ctx, "escalate", "stale")
	m.Bucket(ctx, "raise", 20)
	m.Notification(ctx, "NOTIFICATION_STATE_FAILED", "NO_ON_CALL")
	m.InternalCall("rule", "/iot.alarm.v1.InternalService/ApplySignal", "allowed")
	m.InternalCall("private-key", "/iot.alarm.v1.InternalService/GetSignalResult", "denied")
	m.Integrity(ctx, "seq")
	m.RealtimeError(ctx, "device")
	m.FuturePartitions(3)
	families, err := reg.Gather()
	require.NoError(t, err)
	assert.Len(t, families, 14)
	for _, family := range families {
		assert.NotContains(t, family.String(), "private-key")
		switch family.GetName() {
		case "iot_alarm_signal_sli_total":
			for _, sample := range family.Metric {
				want := 2.0
				if sample.Label[0].GetValue() == "other" {
					want = 0
				}
				assert.Equal(t, want, sample.GetCounter().GetValue())
			}
		case "iot_alarm_pending_age_seconds":
			assert.Zero(t, family.Metric[0].Gauge.GetValue())
		case "iot_alarm_bucket_members":
			assert.Equal(t, 20.0, family.Metric[0].Histogram.GetSampleSum())
		}
	}
}
