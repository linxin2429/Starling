package pg

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func TestProofSequences(t *testing.T) {
	t.Parallel()
	source := seqs{0, 1, math.MaxInt64}
	v, err := source.Value()
	require.NoError(t, err)
	require.Equal(t, "{0,1,9223372036854775807}", v)
	var out seqs
	require.NoError(t, out.Scan(v))
	require.Equal(t, source, out)
	require.NoError(t, out.Scan([]byte("{3,4}")))
	require.Equal(t, seqs{3, 4}, out)
	require.NoError(t, out.Scan(nil))
	require.Nil(t, out)
	for _, corrupt := range []any{7, "", "0", "{", "}", "{}", "{-1}", "{1,,2}", "{NULL}", "{9223372036854775808}"} {
		require.ErrorIs(t, out.Scan(corrupt), coverage.ErrEvidence)
	}
	_, err = seqs{-1}.Value()
	require.ErrorIs(t, err, coverage.ErrEvidence)
}

func TestProofOrigin(t *testing.T) {
	t.Parallel()
	j := Journal{Partitions: 2}
	for _, stream := range []string{
		"", "UPLINK", "UPLINK_", "UPLINK_-1", "UPLINK_00", "UPLINK_+1", "UPLINK_2", "UPLINK_10000",
		"EVENTS_0_replay", "OTHER_0", "SCRIPT_RETRY_p0",
	} {
		_, _, err := j.validateBatches([]coverage.Completion{{Stream: stream}})
		require.ErrorIs(t, err, coverage.ErrEvidence)
	}
	for _, b := range []coverage.Completion{
		{Stream: "UPLINK_0", Written: true},
		{Stream: "SCRIPT_RETRY", Written: true},
		{Stream: "SCRIPT_RETRY", MaxRetrySeq: 1},
		{Stream: "EVENTS_1", MaxEventSeq: []int64{0, 1}},
		{Stream: "EVENTS_0", MaxRetrySeq: 1},
	} {
		require.False(t, j.knownStream(b))
	}
	for _, b := range []*missingRow{
		{Target: 1, LastBlock: "xx"},
		{Target: 8193, FirstBlock: "ab"},
		{Target: 8193, Interior: 8193},
	} {
		_, err := b.remaining()
		require.Error(t, err)
	}
}
