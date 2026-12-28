package subscription

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPendingCapacity(t *testing.T) {
	t.Parallel()
	require.Equal(t, capacityFor(1), capacityFor(0))
	require.Equal(t, capacity{count: 25000, bytes: 256 << 20}, capacityFor(2))
	limits := capacityFor(3)
	require.LessOrEqual(t, limits.count*3, int64(50000))
	require.LessOrEqual(t, limits.bytes*3, int64(512<<20))
	require.False(t, limits.high(limits.count*4/5, limits.bytes*4/5-1))
	require.True(t, limits.high(limits.count*4/5+1, 0))
	require.True(t, limits.high(0, limits.bytes*4/5+1))
}
