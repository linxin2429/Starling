package observe

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNotificationBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	m := New(reg)
	m.Request(ctx, "NOTIFICATION_SOURCE_ALARM", "accepted")
	m.Target(ctx, "CHANNEL_TYPE_ALI_SMS", "NOTIFICATION_STATE_ACCEPTED", "ok")
	m.Attempt(ctx, "CHANNEL_TYPE_ALI_SMS", "DISPATCH_OPERATION_SEND", "DISPATCH_RESULT_ACCEPTED")
	m.Receipt(ctx, "ali_sms", "confirmed")
	m.Receipt(ctx, "ali_sms", "duplicate")
	m.Ready("send", "smtp", 2*time.Second)
	m.Unresolved("smtp", "unknown", 2)
	m.Inbox(ctx, "ok", 2*time.Second)
	m.Dispatch(ctx, "ali_sms", "ok", 5*time.Second)
	m.Merged(ctx, "ali_sms", 3)
	m.InternalCall("notify-egress", "/iot.notify.v1.InternalService/ArmDispatch", "allowed")
	m.InternalCall("private-identity", "ArmDispatch", "denied")
	m.Integrity(ctx, "digest")
	m.SLI(ctx, "inbox", true)
	m.SLI(ctx, "dispatch", true)
	m.SLI(ctx, "dispatch", false)
	m.FuturePartitions(3)
	all, err := reg.Gather()
	require.NoError(t, err)
	require.Equal(t, 13, len(all))
	counts := map[string]float64{}
	for _, family := range all {
		for _, sample := range family.Metric {
			if sample.Counter != nil && sample.Counter.GetValue() > 0 {
				counts[family.GetName()] += sample.Counter.GetValue()
				assert.NotContains(t, sample.String(), "private-")
				assert.NotContains(t, sample.String(), "other")
			}
		}
	}
	assert.Equal(t, map[string]float64{
		"iot_notify_requests_total":           1,
		"iot_notify_targets_total":            1,
		"iot_notify_attempts_total":           1,
		"iot_notify_receipts_total":           2,
		"iot_notify_merged_members_total":     3,
		"iot_notify_internal_calls_total":     2,
		"iot_notify_integrity_failures_total": 1,
		"iot_notify_sli_total":                3,
	}, counts)
}

func TestBatchResults(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := New(reg)
	m.BatchResult("CHANNEL_TYPE_SMTP", "acceptance", 7, 10)
	m.BatchResult("smtp", "delivery", 0, 0)
	m.BatchResult("smtp", "acceptance", 15, 10)
	m.BatchResult("smtp", "acceptance", -1, 10)
	m.BatchScanned(time.Unix(999, 0))
	m.BatchScanned(time.Time{})
	all, err := reg.Gather()
	require.NoError(t, err)
	results := map[string]float64{}
	for _, family := range all {
		switch family.GetName() {
		case "iot_notify_batch_targets":
			for _, sample := range family.Metric {
				labels := map[string]string{}
				for _, label := range sample.GetLabel() {
					labels[label.GetName()] = label.GetValue()
				}
				assert.Equal(t, "smtp", labels["channel"])
				results[labels["objective"]+"/"+labels["role"]] = sample.GetGauge().GetValue()
			}
		case "iot_notify_batch_scan_timestamp_seconds":
			results["scan"] = family.Metric[0].GetGauge().GetValue()
		}
	}
	assert.Equal(t, map[string]float64{
		"acceptance/success": 7, "acceptance/eligible": 10,
		"delivery/success": 0, "delivery/eligible": 0, "scan": 999,
	}, results)
}
