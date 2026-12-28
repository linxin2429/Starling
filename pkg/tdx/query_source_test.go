package tdx

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSourcePrefix(t *testing.T) {
	t.Parallel()
	mk := func() *Query {
		return NewQuery("iot_d30", "rprop_"+dev1).Select(Col("ts"), Col("mid")).Tenant(tid).Devices(dev2).TimeRange(t0, t1).OrderByKey(OrderAsc, "mid").Limit(1000)
	}
	values := []int64{0, 3, math.MaxInt64}
	q := mk().SourcePrefix(values)
	values[1] = 42
	sql, err := q.Build()
	require.NoError(t, err)
	assert.Contains(t, sql, "`source_seq` > 0 AND ((`source_partition` = 0 AND `source_seq` <= 0) OR (`source_partition` = 1 AND `source_seq` <= 3) OR (`source_partition` = 2 AND `source_seq` <= 9223372036854775807))")
	for _, cut := range [][]int64{nil, {}, {10, -1}, make([]int64, 1025)} {
		_, err = mk().SourcePrefix(cut).Build()
		assert.ErrorIs(t, err, ErrInvalidQuery)
	}
	sql, err = mk().SourcePrefix(make([]int64, 1024)).Build()
	require.NoError(t, err)
	assert.Equal(t, 1024, strings.Count(sql, "`source_partition` = "))
}

func TestInterpolationRange(t *testing.T) {
	t.Parallel()
	mk := func(left, right time.Time) *Query {
		return NewQuery("iot_d30", "p_"+dev1).Select(IRowTS(), Interp("c_temp")).Tenant(tid).Devices(dev1).
			TimeRange(t0, t1).InterpRange(left, right, time.Hour, FillLinear).Limit(24)
	}
	q, err := mk(t0.Add(time.Hour), t1.Add(-time.Hour)).Build()
	require.NoError(t, err)
	assert.Contains(t, q, "RANGE('2026-11-08T01:00:00.000Z', '2026-11-08T23:00:00.000Z') EVERY(1h)")
	for _, pair := range [][2]time.Time{{t0.Add(-time.Second), t0}, {t1, t0}, {t0, t1}} {
		_, err = mk(pair[0], pair[1]).Build()
		assert.ErrorIs(t, err, ErrInvalidQuery)
	}
	_, err = mk(t0, t0).Build()
	require.NoError(t, err)
}
