package load

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

const sampleFixture = `version: 1
name: samples
seed: 86
targets: [tcp://127.0.0.1:1883]
tenants: [a, b]
groups:
  - {name: first, profile: json2, count: 5, tenant_counts: {a: 1, b: 4}, temperature: -1.5}
  - {name: second, profile: json2, count: 3, product: other}
connect: {rate: 8}
load: {rate: 8, sample_interval: 1s, mix: {property: 100}}
phases:
  - {name: warmup, duration: 2s, load_ratio: 0.5}
  - {name: steady, duration: 3s, measure: true}
  - {name: drain, duration: 1s, load_ratio: 0}
`

func TestScheduledSamplesIndependentOfShards(t *testing.T) {
	sc, err := scenario.Parse([]byte(sampleFixture))
	require.NoError(t, err)
	single := sampledAt(t, sc, 1)
	require.Equal(t, single, sampledAt(t, sc, 3))
	require.Len(t, single, 8)
	for _, times := range single {
		require.Len(t, times, 4)
		require.Less(t, times[0], 2*time.Second)
		require.GreaterOrEqual(t, times[1], 2*time.Second)
		require.Equal(t, time.Second, times[2]-times[1])
		require.Equal(t, time.Second, times[3]-times[2])
		require.Less(t, times[3], 5*time.Second)
	}
	*sc.Seed++
	require.NotEqual(t, single, sampledAt(t, sc, 1))
}

func sampledAt(t *testing.T, sc *scenario.Scenario, count int) map[int][]time.Duration {
	t.Helper()
	at := map[int][]time.Duration{}
	for n := range count {
		shard := scenario.Shard{Index: n, Count: count}
		s := NewSchedule(sc, shard)
		devices := slices.Collect(sc.Devices(shard))
		s.Enable(0, false)
		for ms := time.Duration(0); ms < 6*time.Second; ms += Slice {
			due, target := s.Step(ms, Slice, 1)
			require.Equal(t, len(due), int(target))
			for _, ix := range due {
				global := devices[ix].Number
				at[global] = append(at[global], ms)
			}
		}
	}
	return at
}

func TestScheduledAcquisition(t *testing.T) {
	sc, err := scenario.Parse([]byte(sampleFixture))
	require.NoError(t, err)
	g := NewGenerator(sc, scenario.Device{})
	for i := range int64(6) {
		planned := (i + 1) * 1000
		m := g.Scheduled(0, planned, planned+321)
		require.Equal(t, Message{
			Kind: Property, Properties: 1, Width: 2, Seq: i + 1, Temperature: -1.5,
			PlannedMS: planned, Timestamp: planned - 100,
		}, m)
	}
}
