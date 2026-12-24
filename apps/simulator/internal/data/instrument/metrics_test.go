package instrument

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestSimulatorMetrics(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	m := New(reg)
	m.Connect("first", "ok")
	m.Online("first", 2)
	m.Online("first", -1)
	m.Disconnect("first", "sim")
	m.Queue("first", 11)
	m.Queue("first", -3)
	m.Uplink("first", "property", "ok")
	m.Resend("scenario", 4)
	m.Commit("first", time.Millisecond)
	m.Reply("first", 10*time.Millisecond)
	m.Lag(80 * time.Millisecond)
	m.Downlink("first", "duplicate")
	m.Command("service_async", "ok")
	values, err := reg.Gather()
	require.NoError(t, err)
	counters := map[string]float64{}
	for _, family := range values {
		require.Len(t, family.GetMetric(), 1)
		metric := family.GetMetric()[0]
		for _, label := range metric.GetLabel() {
			require.Contains(t, []string{"group", "by", "result", "kind", "cause"}, label.GetName())
		}
		counters[family.GetName()] = metric.GetGauge().GetValue() + metric.GetCounter().GetValue() + float64(metric.GetHistogram().GetSampleCount())
	}
	require.Equal(t, map[string]float64{
		"iot_simulator_connections": 1, "iot_simulator_connects_total": 1,
		"iot_simulator_disconnects_total": 1, "iot_simulator_outbox_messages": 8,
		"iot_simulator_uplink_messages_total": 1, "iot_simulator_uplink_resends_total": 4,
		"iot_simulator_uplink_commit_duration_seconds": 1, "iot_simulator_uplink_reply_duration_seconds": 1,
		"iot_simulator_schedule_lag_seconds": 1, "iot_simulator_downlink_messages_total": 1, "iot_simulator_commands_total": 1,
	}, counters)
}
