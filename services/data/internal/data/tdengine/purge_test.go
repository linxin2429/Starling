package tdengine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/purge"
)

func TestPurgePrefixes(t *testing.T) {
	t.Parallel()
	m, err := purge.Manifest()
	require.NoError(t, err)
	var tiers []string
	for _, spec := range tdx.DatabaseSpecs() {
		if spec.Tier != "" {
			tiers = append(tiers, spec.Name)
		}
	}
	key := schema.Key{TenantID: idgen.New(), ProductID: idgen.New()}
	for i := range m.TDEngine {
		s := &m.TDEngine[i]
		for _, database := range s.Databases {
			target := schema.Target{Database: database, Stable: s.Name}
			switch s.Name {
			case "prop_{pid}":
				target = schema.ProductTable(database, key)
			case "rprop_{pid}":
				target = schema.MirrorTable(database, key)
			}
			require.NoError(t, target.Validate(tiers))
			_, prefix := tableNames(target)
			require.Equal(t, prefix+"_", s.Prefix, s.Name)
		}
	}
}
