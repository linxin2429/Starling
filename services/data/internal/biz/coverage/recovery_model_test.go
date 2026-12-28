package coverage

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestModelWitnessValidation(t *testing.T) {
	t.Parallel()
	m := ModelWitness{
		TenantID: idgen.New(), ProductID: idgen.New(), Path: "Temp", Version: 3, Kind: "FLOAT", Unit: "K",
		Numeric: true, RawRevision: 1, MirrorRevision: 1, Digest: strings.Repeat("a", 64), Previous: strings.Repeat("b", 64),
	}
	require.NoError(t, m.Validate())
	for _, edit := range []func(*ModelWitness){
		func(m *ModelWitness) { m.RawRevision = 0 },
		func(m *ModelWitness) { m.MirrorRevision = 0 },
		func(m *ModelWitness) { m.Numeric = false },
		func(m *ModelWitness) { m.Digest = "00" },
		func(m *ModelWitness) { m.Previous = strings.Repeat("X", 64) },
		func(m *ModelWitness) { m.Path = "" },
		func(m *ModelWitness) { m.Unit = strings.Repeat("X", 129) },
	} {
		invalid := m
		edit(&invalid)
		require.ErrorIs(t, invalid.Validate(), ErrEvidence)
	}
	m.Numeric, m.MirrorRevision = false, 0
	require.NoError(t, m.Validate())
}
