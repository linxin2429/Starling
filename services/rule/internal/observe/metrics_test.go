package observe

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestSLIThresholds(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := New(reg)
	ctx := t.Context()
	for _, tc := range []struct {
		d      time.Duration
		result string
	}{
		{500 * time.Millisecond, "ok"},
		{500*time.Millisecond + 1, "ok"},
		{2 * time.Second, "ok"},
		{2*time.Second + 1, "ok"},
		{0, "timeout"},
		{0, "error"},
		{-1, "ok"},
	} {
		m.Decision(ctx, "property", tc.result, tc.d)
		m.FirstDispatch(ctx, "alarm", tc.result, tc.d)
		m.SubIndex(ctx, tc.result, tc.d)
	}
	families, err := reg.Gather()
	require.NoError(t, err)
	seen := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "iot_rule_sli_total" {
			continue
		}
		for _, sample := range family.Metric {
			if value := sample.Counter.GetValue(); value > 0 {
				seen[sample.Label[0].GetValue()+"/"+sample.Label[1].GetValue()] = value
			}
		}
	}
	assert.Equal(t, map[string]float64{
		"decision/good": 1, "decision/bad": 6,
		"dispatch/good": 3, "dispatch/bad": 4,
		"index/good": 3, "index/bad": 4,
	}, seen)
}

func TestProcessObservations(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := New(reg)
	ctx := t.Context()
	m.Candidates(ctx, "property", 0)
	m.Engine(ctx, "step", time.Millisecond)
	m.EngineDecision(ctx, "predicate", "unknown")
	m.State(ctx, "write", "conflict")
	m.Late(ctx, "sample", time.Second)
	m.ScopeLag(time.Second)
	m.ScopeGap(ctx, "sequence")
	m.Blocked(ctx, ScopeUnavailable)
	m.SourceGap(ctx, GapDevice, GapDeadLetter, 2)
	m.SourceResumed(ctx, ruleengine.Missing)
	m.SourceSealed("EVENTS_0", "rule-eval", true)
	m.ArchiveCheck(ctx, "MISSING")
	m.ArchiveRepair(ctx, "deferred")
	m.Archive(700, 1000, 2)
	m.Pending("wait", 4, 3*time.Second)
	m.Action(ctx, "alarm", "succeeded")
	m.Attempt(ctx, "alarm", "succeeded")
	m.Guard(ctx, "hop")
	m.QuotaRejected(ctx, "rules_per_tenant")
	m.QuotaRejected(ctx, "subscriptions_per_tenant")
	m.Cleanup(ctx, "wait", "deleted", 9)
	m.FuturePartitions(3)
	m.SinkDispatch(ctx, "publish", "target_full")
	m.SinkOldest("takeover", 2*time.Minute)
	m.SinkAttempt(ctx, "https", "unknown")
	m.SinkAttempt(ctx, "mqtt", "no_subscribers")
	m.SinkDuration(ctx, "https", "report", time.Second)
	m.SinkBudget("target", "bytes", 0.8)
	m.SinkCircuits("open", 1)
	m.SinkAuthorization(ctx, "denied")
	m.SubPending(7, time.Minute)
	m.SubGap(ctx, "restore")
	m.SubRequest(ctx, "pull", "empty")
	m.SubRequest(ctx, "release_slot", "error")
	m.SubReceipt(ctx, "duplicate")
	m.SubSessions(1)
	families, err := reg.Gather()
	require.NoError(t, err)
	seen := map[string]float64{}
	for _, family := range families {
		for _, sample := range family.Metric {
			switch {
			case sample.Gauge != nil:
				seen[family.GetName()] = sample.Gauge.GetValue()
			case sample.Counter != nil && sample.Counter.GetValue() > 0:
				assert.NotContains(t, sample.String(), "other")
				seen[family.GetName()] += sample.Counter.GetValue()
			case sample.Histogram != nil:
				seen[family.GetName()] += float64(sample.Histogram.GetSampleCount())
			}
		}
	}
	assert.Equal(t, 2.0, seen["iot_rule_source_gaps_total"])
	assert.Equal(t, 1.0, seen["iot_rule_source_sealed"])
	assert.Equal(t, 1.0, seen["iot_rule_engine_candidates"])
	assert.Equal(t, 2.0, seen["iot_rule_archive_gaps"])
	assert.Equal(t, 9.0, seen["iot_rule_cleanup_rows_total"])
	assert.Equal(t, 2.0, seen["iot_rule_quota_rejections_total"])
	assert.Equal(t, 120.0, seen["iot_rule_sink_dispatch_oldest_seconds"])
	assert.Equal(t, 60.0, seen["iot_rule_sub_index_oldest_seconds"])
	assert.Equal(t, 1.0, seen["iot_rule_sink_duration_seconds"])
	assert.Equal(t, 2.0, seen["iot_rule_sink_attempts_total"])
	assert.Equal(t, 1.0, seen["iot_rule_sub_receipts_total"])
}
