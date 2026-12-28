package export

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

func TestRollupExportQuality(t *testing.T) {
	t.Parallel()
	for kind, name := range map[rollup.Quality]string{
		rollup.NotCovered: "NOT_COVERED", rollup.Gap: "GAP", rollup.Pending: "PENDING",
		rollup.Empty: "EMPTY", rollup.Stale: "STALE",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := &rollup.Point{Revision: 3, ComputeTime: time.UnixMilli(100), Quality: kind}
			row := rollupRow("device", "p", "day", p)
			require.Equal(t, name, row[5])
			if kind == rollup.NotCovered || kind == rollup.Pending {
				require.Empty(t, row[4])
				require.Empty(t, row[6])
				require.Empty(t, row[7])
			}
			if kind == rollup.Stale {
				require.Equal(t, "0", row[8])
			} else {
				require.Empty(t, row[8])
			}
			for _, value := range row[9:] {
				require.Empty(t, value)
			}
		})
	}
}
