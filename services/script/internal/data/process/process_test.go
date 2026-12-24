package process

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResourceAccounting(t *testing.T) {
	require.Error(t, LimitData(10))
	cpu, err := CPU(os.Getpid())
	require.NoError(t, err)
	require.Positive(t, cpu)
	cpu2, err := CPU(0)
	require.NoError(t, err)
	require.GreaterOrEqual(t, cpu2, cpu)
	_, err = CPU(1 << 25)
	require.Error(t, err)
	size, err := DataSize(os.Getpid())
	require.NoError(t, err)
	require.Positive(t, size)
	_, err = DataSize(-1)
	require.Error(t, err)
	for _, invalid := range []string{"", "VmData: -1 kB", "VmData: abc kB", "VmData: 4 KB"} {
		_, err = parseSize([]byte(invalid))
		require.Error(t, err)
	}
}
