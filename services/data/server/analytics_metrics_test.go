package server

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnalyticsMetrics(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	reg := prometheus.NewRegistry()
	m := newAnalyticsMetrics(reg)
	m.Scanned(ctx, "state", 100)
	m.Fallback(ctx, "split")
	m.Rollup(ctx, "hour", "published", 15*time.Minute)
	m.Rollup(ctx, "hour", "repaired", time.Hour)
	m.Rollup(ctx, "day", "gap", time.Hour)
	m.RollupScanned("day", 1, time.Unix(1200, 0))
	m.RollupScanned("day", 0, time.Time{})
	m.RollupIntegrity(ctx, "missing")
	m.Export(ctx, "csv", "succeeded", time.Minute)
	m.StageBytes(ctx, "retry", 1024)
	m.StatusPrefixAtRisk(8)
	m.StatusInvalid(ctx, "missing")
	m.AggregatePart(ctx, "completed")
	m.ArchiveCheck(ctx, "MATCH")
	m.Grant(ctx, "query", "unavailable")
	m.Orphan(ctx, "manifest", 3)
	m.LastInspection(time.Unix(1234, 0))
	m.LastInspection(time.Time{})
	all, err := reg.Gather()
	require.NoError(t, err)
	require.Equal(t, 16, len(all))
	for _, family := range all {
		switch family.GetName() {
		case "iot_data_rollup_delay_seconds":
			assert.Equal(t, 1, len(family.Metric))
			h := family.Metric[0].Histogram
			assert.Equal(t, uint64(1), h.GetSampleCount())
			assert.Equal(t, 900.0, h.GetSampleSum())
		case "iot_data_rollup_overdue":
			assert.Equal(t, 1.0, family.Metric[0].Gauge.GetValue())
		case "iot_data_rollup_scan_timestamp_seconds":
			assert.Equal(t, 1200.0, family.Metric[0].Gauge.GetValue())
		case "iot_data_last_inspection_timestamp_seconds":
			assert.Equal(t, 1234.0, family.Metric[0].Gauge.GetValue())
		}
	}
}

func TestWriterIngestMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := newWriterMetrics(reg)
	require.NoError(t, err)
	ctx := t.Context()
	m.RuleExec(ctx, "retry", 3*time.Second)
	m.RuleExec(ctx, "written", 5*time.Second)
	m.Checkpoint(false, 30*time.Second)
	m.Checkpoint(true, time.Second)
	m.Missing("UPLINK", 4)
	m.CoverageGap(ctx, "ingest", "epoch")
	m.IngestBatch(ctx, "failed", 8, time.Second)
	m.IngestBatch(ctx, "committed", 2, time.Millisecond)
	m.Mirror(ctx, "invalid", time.Minute)
	m.Mirror(ctx, "written", time.Second)
	all, err := reg.Gather()
	require.NoError(t, err)
	results := map[string]float64{}
	for _, family := range all {
		sample := family.Metric[0]
		switch name := family.GetName(); name {
		case "iot_data_ingest_checkpoint_age_seconds", "iot_data_ingest_checkpoint_ready", "iot_data_ingest_missing_sequences":
			results[name] = sample.GetGauge().GetValue()
		case "iot_data_ingest_merged_blocks_total":
			results[name] = sample.GetCounter().GetValue()
		case "iot_data_rule_exec_delay_seconds", "iot_data_mirror_delay_seconds":
			assert.Equal(t, uint64(1), sample.Histogram.GetSampleCount())
			results[name] = sample.GetHistogram().GetSampleSum()
		}
	}
	assert.Equal(t, map[string]float64{
		"iot_data_ingest_checkpoint_age_seconds": 1,
		"iot_data_ingest_checkpoint_ready":       1,
		"iot_data_ingest_missing_sequences":      4,
		"iot_data_ingest_merged_blocks_total":    2,
		"iot_data_rule_exec_delay_seconds":       5,
		"iot_data_mirror_delay_seconds":          1,
	}, results)
}
