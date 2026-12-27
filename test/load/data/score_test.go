package data

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGates(t *testing.T) {
	t.Parallel()
	assert.Equal(t, summary{}, quantile(nil))
	var latencies []time.Duration
	for i := 100; i > 0; i-- {
		latencies = append(latencies, time.Duration(i)*time.Millisecond)
	}
	assert.Equal(t, summary{Count: 100, P99: 99, Maximum: 100}, quantile(latencies))
	assert.Equal(t, 100*time.Millisecond, latencies[0])
	good := summary{Count: 100, P99: 80, Maximum: 200}
	saturated := saturation{Timeouts: 5, Limited: 3, ServerTimeouts: 4.5, ServerRejections: 2.4}
	r := record{
		Schema:   map[string]summary{createdTable: good, addedColumn: good, widerText: good},
		Baseline: map[string]summary{latest: good, raw: good, aggregate: good},
		Isolated: map[string]summary{latest: good, raw: good, aggregate: good},
		Pressure: []saturation{saturated, saturated},
	}
	require.NoError(t, r.check())
	r.Isolated[raw] = summary{Count: 100, P99: 96}
	require.ErrorContains(t, r.check(), "20%")
	r.Baseline[latest] = summary{Count: 100, P99: 100}
	require.ErrorContains(t, r.check(), "G6 latest")
	r.Schema[addedColumn] = summary{Count: 100, P99: 5000}
	require.ErrorContains(t, r.check(), "G5 add")
	r.Pressure[0].ServerTimeouts = 0
	require.ErrorContains(t, r.check(), "第 1 分钟")
	r.Pressure = nil
	delete(r.Baseline, aggregate)
	require.ErrorContains(t, r.check(), "样本均需")
	require.ErrorContains(t, r.check(), "不足两分钟")
}
