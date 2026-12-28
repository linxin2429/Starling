package conf

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestRollout(t *testing.T) {
	t.Parallel()
	for _, unit := range []string{UnitAPI, UnitWriter} {
		t.Run(unit, func(t *testing.T) {
			t.Parallel()
			a, b := idgen.New(), idgen.New()
			vars := settings(t, unit)
			cfg, err := LoadConfig(configFile, env(vars...))
			require.NoError(t, err)
			gate, err := cfg.Rollout.Compile(cfg.App.Env)
			require.NoError(t, err)
			assert.False(t, gate.Internal(a))
			prod := slices.Concat(vars, []string{"APP__ENV=prod", "ROLLOUT__INTERNAL=" + a.String()})
			cfg, err = LoadConfig(configFile, env(prod...))
			require.NoError(t, err)
			gate, err = cfg.Rollout.Compile(cfg.App.Env)
			require.NoError(t, err)
			assert.True(t, gate.Internal(a))
			assert.False(t, gate.Internal(b))
			assert.False(t, gate.External(a))
			_, err = LoadConfig(configFile, env(append(prod, "ROLLOUT__EXTERNAL="+b.String())...))
			require.ErrorContains(t, err, "rollout.external")
			for _, stage := range []string{"staging", "prod"} {
				_, err = LoadConfig(configFile, env(append(vars,
					"APP__ENV="+stage, "ROLLOUT__INTERNAL=*")...))
				require.ErrorContains(t, err, "rollout.internal")
			}
		})
	}
}
