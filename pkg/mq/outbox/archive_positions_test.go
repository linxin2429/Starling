package outbox

import (
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestArchivePositionsRejectMissingProof(t *testing.T) {
	var r Relay
	WithRuleArchivePositions(RelayConfig{}, nil, nil)(&r)
	require.Nil(t, r.archive.guard)
	require.NoError(t, savePositions(nil, []outcome{{err: errors.New("未确认")}}, 1))
	for _, seq := range []uint64{0, math.MaxInt64 + 1} {
		require.Error(t, savePositions(nil, []outcome{{sequence: seq}}, 1))
	}
}
