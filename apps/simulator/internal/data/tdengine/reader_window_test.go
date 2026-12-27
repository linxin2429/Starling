package tdengine

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
)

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
