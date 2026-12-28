package analytics

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func TestMetricTypes(t *testing.T) {
	var m Metric
	require.True(t, m.Consistent())
	value, err := m.Value(query.Count)
	require.NoError(t, err)
	require.Equal(t, int64(0), value)
	value, err = m.Value(query.First)
	require.NoError(t, err)
	require.Nil(t, value)
	for i, v := range []int64{math.MaxInt64, math.MaxInt64, math.MinInt64, math.MinInt64} {
		require.NoError(t, m.Add(int64(i), v))
	}
	require.True(t, m.Consistent())
	require.Equal(t, "-2", m.Integer.String())
	for fn, want := range map[query.Function]any{
		query.Average: -0.5, query.Sum: float64(-2), query.Count: int64(4),
		query.Minimum: int64(math.MinInt64), query.Maximum: int64(math.MaxInt64),
		query.First: int64(math.MaxInt64), query.Last: int64(math.MinInt64),
	} {
		got, err := m.Value(fn)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err = m.Value(query.Difference)
	require.ErrorIs(t, err, biz.ErrAggregationUnsupported)
	require.ErrorIs(t, m.Add(3, int64(1)), biz.ErrCoverageIncomplete)
	require.ErrorIs(t, m.Add(4, float64(1)), biz.ErrCoverageIncomplete)
	var next Metric
	require.NoError(t, next.Add(10, int64(2)))
	require.NoError(t, m.Append(next))
	require.Zero(t, m.Total())
	require.Error(t, m.Append(next))
}

func TestMetricCompensation(t *testing.T) {
	var m Metric
	for i, v := range []float64{1e16, 1, -1e16} {
		require.NoError(t, m.Add(int64(i), v))
	}
	require.Equal(t, float64(1), m.Total())
	var n Metric
	require.NoError(t, n.Append(m))
	require.NoError(t, n.Append(Metric{}))
	require.Error(t, n.Append(Metric{Count: 2}))
	require.NoError(t, n.Append(Metric{Count: 1, First: 3.0, Last: 3.0, Min: 3.0, Max: 3.0, FirstTS: 3, LastTS: 3, Sum: 3}))
	require.Equal(t, 4.0, n.Total())
	require.Error(t, n.Add(5, math.NaN()))
	require.Error(t, n.Add(5, true))
	require.NoError(t, n.Add(6, math.MaxFloat64))
	require.Error(t, n.Add(7, math.MaxFloat64))
}
