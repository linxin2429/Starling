package schema

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/data/purge"
)

func TestPurgeTargets(t *testing.T) {
	t.Parallel()
	m, err := purge.Manifest()
	require.NoError(t, err)
	want := fixedTargets()
	for _, db := range []string{"iot_d30", "iot_d90", "iot_d365", "iot_d1095"} {
		for _, name := range append(deviceTables(), "prop_{pid}", "rprop_{pid}") {
			want = append(want, Target{Database: db, Stable: name})
		}
	}
	var got []Target
	for i := range m.TDEngine {
		s := &m.TDEngine[i]
		for _, db := range s.Databases {
			got = append(got, Target{Database: db, Stable: s.Name})
		}
	}
	require.ElementsMatch(t, want, got)
}
