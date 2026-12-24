package tdengine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
)

func TestCountWindows(t *testing.T) {
	const m = int64(time.Minute / time.Millisecond)
	s := verify.Series{DB: "iot_d30", Tenant: "a", Product: "x", Devices: 12500, Span: verify.Span{Start: 41, End: 5*m - 4}}
	var spans []verify.Span
	got, err := countWindows(t.Context(), s, func(part verify.Series) ([]verify.Cell, error) {
		require.Equal(t, s.Devices, part.Devices)
		require.Equal(t, s.Product, part.Product)
		require.Equal(t, s.Tenant, part.Tenant)
		if part.Start/m != (part.End-1)/m {
			return nil, context.DeadlineExceeded
		}
		spans = append(spans, part.Span)
		return []verify.Cell{{MS: part.Start / m * m, Rows: 1}}, nil
	})
	require.NoError(t, err)
	require.Len(t, got, 5)
	require.Equal(t, []verify.Span{
		{Start: 41, End: m},
		{Start: m, End: 2 * m},
		{Start: 2 * m, End: 3 * m},
		{Start: 3 * m, End: 4 * m},
		{Start: 4 * m, End: 5*m - 4},
	}, spans)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	n := 0
	timeout := func(verify.Series) ([]verify.Cell, error) {
		n++
		return nil, context.DeadlineExceeded
	}
	_, err = countWindows(canceled, s, timeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, n)
	_, err = countWindows(t.Context(), s, timeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 4, n)
}

func TestReadSegments(t *testing.T) {
	s := verify.Series{Span: verify.Span{Start: 23, End: 300025}}
	const step = 300000
	failure := errors.New("read")
	rows, err := readSegments(t.Context(), s, func(q verify.Series) ([]int64, error) {
		if q.End-q.Start == step {
			return make([]int64, segmentLimit+1), nil
		}
		return []int64{q.Start, q.End - 1}, nil
	})
	require.NoError(t, err)
	require.Equal(t, []int64{23, 150022, 150023, 300022, 300023, 300024}, rows)
	rows, err = readSegments(t.Context(), s, func(q verify.Series) ([]int64, error) {
		if q.Start > s.Start {
			return nil, failure
		}
		return []int64{q.Start}, nil
	})
	require.ErrorIs(t, err, failure)
	require.Nil(t, rows)
	s.End = s.Start + 1
	overfull := func(verify.Series) ([]int64, error) { return make([]int64, segmentLimit+1), nil }
	_, err = readSegments(t.Context(), s, overfull)
	require.ErrorContains(t, err, "单毫秒")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = readSegments(canceled, s, overfull)
	require.ErrorIs(t, err, context.Canceled)
}
