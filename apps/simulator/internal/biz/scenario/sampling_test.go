package scenario

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const samplingConfig = `version: 1
name: observations
seed: 231
targets: [tcp://127.0.0.1:1883]
tenants: [a, b]
groups:
  - {name: one, profile: json2, count: 5, tenant_counts: {a: 2, b: 3}, temperature: 0}
  - {name: two, profile: json2, count: 5}
connect: {rate: 2}
load: {rate: 1, mix: {property: 100}}
phases:
  - {name: warmup, duration: 11s, load_ratio: 0.2}
  - {name: steady, duration: 30s, measure: true}
  - {name: drain, duration: 1s, load_ratio: 0}
`

func TestSamplingPlan(t *testing.T) {
	s, err := Parse([]byte(samplingConfig))
	require.NoError(t, err)
	require.True(t, s.IsSampling())
	require.Equal(t, 10*time.Second, s.Load.SampleInterval)
	plan, slots := s.SamplePlan(Shard{0, 1})
	require.Equal(t, []int64{50000, 10000, 0}, plan.CyclesMS)
	require.Len(t, plan.Lanes, 4)
	require.Len(t, slots, 10)
	require.Zero(t, plan.Lanes[0].Temperature)
	require.InDelta(t, 20, plan.Lanes[2].Temperature, 0)
	require.Equal(t, 3, plan.Lanes[1].Count)
	require.Equal(t, 5, s.Demands()[0].Count)
	for i := range 3 {
		shard := Shard{i, 3}
		partial, members := s.SamplePlan(shard)
		require.Equal(t, plan, partial)
		for j, d := range slices.Collect(s.Devices(shard)) {
			require.Equal(t, slots[d.Number], members[j])
			lane := partial.Lanes[members[j].Lane]
			require.Equal(t, d.Key, lane.Key)
			require.Equal(t, s.Groups[d.Group].Name, lane.Group)
		}
	}
	seen := map[int64]bool{}
	for i, group := range plan.Timings(1) {
		if i == 0 {
			require.Equal(t, int64(5000), absDiff(group.OffsetMS(0), group.OffsetMS(1)))
		}
		for j := range plan.Lanes[i].Count {
			ms := group.OffsetMS(j)
			require.GreaterOrEqual(t, ms, int64(0))
			require.Less(t, ms, int64(10000))
			require.Zero(t, ms%10)
			seen[ms] = true
		}
	}
	require.Greater(t, len(seen), 6)
	require.Zero(t, plan.Timings(2)[0].OffsetMS(0))
	s, err = Parse([]byte(demo))
	require.NoError(t, err)
	plan, slots = s.SamplePlan(Shard{0, 1})
	require.Nil(t, plan)
	require.Empty(t, slots)
}

func absDiff(a, b int64) int64 { return max(a, b) - min(a, b) }

func TestSamplingRejectsInconsistentPlan(t *testing.T) {
	for _, tc := range [][2]string{
		{"a: 2, b: 3", "a: 1, b: 3"},
		{"a: 2, b: 3", "c: 2, b: 3"},
		{"a: 2, b: 3", "a: -1, b: 6"},
		{"tenant_counts:", "tenant: a, tenant_counts:"},
		{"temperature: 0", "temperature: .inf"},
		{"two, profile: json2", "two, profile: json4"},
		{"one, profile: json2", "one, profile: json4"},
		{"count: 5}", "count: 5, mqtt: 3.1.1}"},
		{"count: 5}", "count: 5, weight: 2}"},
		{"property: 100", "event: 100"},
		{"load: {", "load: {offline: skip, "},
		{"rate: 1, mix", "rate: 3, mix"},
		{"rate: 1, mix", "sample_interval: 33ms, mix"},
		{"ratio: 0.2", "ratio: 0.7"},
		{"duration: 30s", "duration: 3s"},
		{"measure: true", "measure: false"},
		{"duration: 1s", "duration: 333ms"},
		{"ratio: 0.2", "ratio: 0.00000001"},
		{"ratio: 0.2", "ratio: .nan"},
	} {
		t.Run(tc[1], func(t *testing.T) {
			_, err := Parse([]byte(strings.Replace(samplingConfig, tc[0], tc[1], 1)))
			require.Error(t, err)
		})
	}
}

func TestM1StaticAllocation(t *testing.T) {
	for name, factor := range map[string]int{"p3-m1": 1, "p3-m1-10k": 10} {
		s, err := Read("../../../../../configs/simulator/" + name + ".yaml")
		require.NoError(t, err)
		require.Equal(t, 100000/factor, s.Count())
		require.Len(t, s.Tenants, 10)
		require.Len(t, s.Demands(), 100)
		require.Equal(t, 180, int(s.Phases[1].Duration/s.Load.SampleInterval))
		for _, tenant := range s.Tenants {
			for j, n := range []int{1500, 1500, 1500, 1500, 1500, 1500, 800, 100, 80, 20} {
				require.Contains(t, s.Demands(), Demand{Key{tenant, fmt.Sprintf("p%02d", j+1), "secret"}, "json2", n / factor})
			}
		}
		require.Equal(t, s.Groups[9].Product, s.Groups[10].Product)
		require.Equal(t, 100/factor, s.Groups[9].Count)
		require.Equal(t, s.Groups[9].Count, s.Groups[10].Count)
	}
}
