package fleet

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
)

type shardAPI struct {
	sample
	devices map[string]*shardDriver
}

func (a *shardAPI) ChangeTime(_ context.Context, _, id string) (int64, error) {
	return a.devices[id].slot.accepted.Load(), nil
}

type shardDriver struct {
	sample
	kinds []load.Kind
}

func (d *shardDriver) Submit(ctx context.Context, phase int, m load.Message, sampled bool) error {
	d.kinds = append(d.kinds, m.Kind)
	return d.sample.Submit(ctx, phase, m, sampled)
}

func runShard(t *testing.T, s *scenario.Scenario, c *provision.Catalog, shard scenario.Shard, out map[string][]load.Kind) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		p := Params{ID: "shard", Start: clock.Real().Now(), Shard: shard}
		r, err := New(s, c, p)
		require.NoError(t, err)
		api := &shardAPI{devices: map[string]*shardDriver{}}
		setup := Setup{
			API: api, Clock: clock.Real(), Metrics: api, Connection: func(ledger.Connection) {},
			Factory: func(s *Slot) (Driver, error) {
				d := &shardDriver{}
				d.slot = s
				d.clk = clock.Real()
				api.devices[s.Credential.DeviceID] = d
				return d, nil
			},
		}
		require.NoError(t, r.Execute(t.Context(), setup))
		report := r.Stats.Close()
		require.True(t, report.Valid, "%v", report.Checks)
		for id, d := range api.devices {
			require.NotContains(t, out, id)
			require.Len(t, d.kinds, 30)
			out[id] = d.kinds
		}
	})
}

func TestShardedFleet(t *testing.T) {
	s, err := scenario.Parse([]byte(`version: 1
name: shard
seed: 20261222
targets: [tcp://127.0.0.1:1883]
tenants: [a, b]
groups:
 - {name: first, count: 500, profile: json4}
 - {name: second, count: 500, profile: raw4}
connect: {rate: 1000, margin: 1s}
load: {rate: 1000, mix: {property: 90, event: 5, batch: 2, reply: 3}}
phases: [{name: test, duration: 30s, measure: true}]
`))
	require.NoError(t, err)
	c := &provision.Catalog{Devices: map[string][]provision.Credential{}}
	for _, d := range s.Demands() {
		pid := d.Tenant + d.Product
		c.Meta.Products = append(c.Meta.Products, provision.Product{Key: d.Key, ProductID: pid, TenantID: d.Tenant, Profile: d.Profile})
		for i := range d.Count {
			c.Devices[pid] = append(c.Devices[pid], provision.Credential{DeviceID: pid + strconv.Itoa(i)})
		}
	}
	a, b := map[string][]load.Kind{}, map[string][]load.Kind{}
	runShard(t, s, c, scenario.Shard{Count: 1}, a)
	for i := range 4 {
		runShard(t, s, c, scenario.Shard{Index: i, Count: 4}, b)
	}
	require.Len(t, a, 1000)
	require.Equal(t, a, b)
}
