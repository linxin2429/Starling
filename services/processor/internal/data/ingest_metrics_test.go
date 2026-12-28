package data

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

func TestIngestMetrics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, "ok"},
		{context.DeadlineExceeded, "timeout"},
		{ingest.ErrAmbiguous, "ambiguous"},
		{errors.Join(ingest.ErrConflict, &jetstream.APIError{ErrorCode: 10164}), "conflict"},
		{&jetstream.APIError{ErrorCode: 10071}, "stale"},
		{&jetstream.APIError{ErrorCode: 10077}, "error"},
		{context.Canceled, "error"},
	} {
		require.Equal(t, tc.want, verifyResult(tc.err))
	}
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, []string{"p0"})
	require.NoError(t, err)
	m.observeReceipt(receiptSource{partition: 0}, 5, 643)
	m.observeReceipt(receiptSource{pool: "p0"}, 2, 610)
	m.planSize.WithLabelValues("0", phaseIngress).Observe(3000)
	m.verifyDuration.WithLabelValues("0", "ok").Observe(.011)
	families, err := reg.Gather()
	require.NoError(t, err)
	sums := make(map[string]float64)
	for _, family := range families {
		for _, series := range family.Metric {
			h := series.GetHistogram()
			if h == nil || h.GetSampleCount() == 0 {
				continue
			}
			sums[family.GetName()] += h.GetSampleSum()
			if family.GetName() == "iot_processor_ingest_receipt_size_bytes" {
				labels := make(map[string]string, len(series.Label))
				for _, key := range series.Label {
					labels[key.GetName()] = key.GetValue()
				}
				require.Len(t, labels, 3)
				partition, pool := labels["partition"], labels["pool"]
				require.True(t, partition == "0" && pool == "" || partition == "" && pool == "p0")
			}
		}
	}
	require.Equal(t, map[string]float64{
		"iot_processor_ingest_receipt_size_bytes":   1253,
		"iot_processor_ingest_plan_size_bytes":      3000,
		"iot_processor_ingest_verification_seconds": .011,
	}, sums)
}

func TestIngestCardinalityAndCapacity(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	pools := make([]string, 160)
	for n := range pools {
		pools[n] = "p" + strconv.Itoa(n)
	}
	m, err := NewMetrics(reg, pools)
	require.NoError(t, err)
	i := &Ingest{metrics: m, parts: make([]ingestPartition, 16)}
	for p := range i.parts {
		if p != 9 {
			i.parts[p].space.sample(mq.StreamUsage{MaxBytes: 100, Bytes: uint64(100 - p)})
		}
		m.observeReceipt(receiptSource{partition: p}, 3, 749)
	}
	i.reportUsage()
	for _, name := range pools {
		m.observeReceipt(receiptSource{pool: name}, 2, 638)
	}
	families, err := reg.Gather()
	require.NoError(t, err)
	usage := make(map[string]float64)
	var receipts int
	for _, family := range families {
		switch family.GetName() {
		case "iot_processor_ingest_plan_usage_ratio":
			for _, series := range family.Metric {
				usage[series.Label[0].GetValue()] = series.GetGauge().GetValue()
			}
		case "iot_processor_ingest_receipt_size_bytes":
			receipts = len(family.Metric)
		}
	}
	require.Len(t, usage, 9)
	require.Equal(t, .92, usage["other"])
	require.Equal(t, 74, receipts)
}
