package conf

import (
	"crypto/rand"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

func TestIngestConfig(t *testing.T) {
	t.Parallel()
	proof := idgen.NewString()
	maintenance := mq.DefaultConfig()
	maintenance.Servers = []string{"nats://127.0.0.1:4222"}
	maintenance.User = "ingest-plan-maintainer"
	maintenance.Password = rand.Text()
	good := IngestConfig{
		SourceEpoch: idgen.NewString(), BlockSize: 4096, Replicas: 3, ScriptPools: []string{"p0", "p1"},
		BaselinePath: "activation.json", PlanMaintainerNATS: maintenance,
	}
	require.NoError(t, good.validate(proof, true))
	require.NoError(t, IngestConfig{}.validate("", false))
	require.Error(t, IngestConfig{}.validate("", true))
	require.Error(t, good.validate(uuid.NewString(), true))
	for _, mutate := range []func(*IngestConfig){
		func(c *IngestConfig) { c.SourceEpoch = uuid.NewString() },
		func(c *IngestConfig) { c.BaselinePath = "" },
		func(c *IngestConfig) { c.BlockSize = 0 },
		func(c *IngestConfig) { c.Replicas = 1 },
		func(c *IngestConfig) { c.ScriptPools = nil },
		func(c *IngestConfig) { c.ScriptPools = []string{"p0", "p0"} },
		func(c *IngestConfig) { c.ScriptPools = []string{"p0.*"} },
		func(c *IngestConfig) { c.PlanMaintainerNATS.User = "data-writer" },
		func(c *IngestConfig) { c.PlanMaintainerNATS.Password = "" },
		func(c *IngestConfig) { c.PlanMaintainerNATS.Servers = nil },
	} {
		cfg := good
		mutate(&cfg)
		require.Error(t, cfg.validate(proof, true))
	}
}
