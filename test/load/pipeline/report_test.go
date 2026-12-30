package pipeline

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func measured(phase string, groups ...string) []groupResult {
	out := make([]groupResult, len(groups))
	for i, g := range groups {
		out[i] = groupResult{Phase: phase, Group: g, Sent: 100, Expected: 100, OK: 100, P99: 10, LastOK: 100000}
	}
	return out
}

func TestScriptAcceptance(t *testing.T) {
	cases := []struct {
		name   string
		phases []string
		groups []string
	}{
		{scriptLoop, []string{"before", "fault"}, []string{"x", "y", "b"}},
		{scriptAlloc, []string{"before", "fault", "crash", "recover"}, []string{"a", "b", "c", "e"}},
		{scriptDown, []string{"before", "fault", "recover"}, []string{"a", "b", "c", "d"}},
		{scriptMedium, []string{"before", "cost2", "cost5", "one_processor"}, []string{"a", "b", "d"}},
		{scriptSlow, []string{"before", "slow", "large"}, []string{"a", "b", "d"}},
		{scriptTenant, []string{"steady", "backlog", "rolling"}, []string{"a", "d"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := testLayout(t, tc.name)
			r := report{Scenario: l.Name, ID: l.runID, Devices: l.devices(), Valid: true}
			events := map[string]int64{"proxy_stop": 5000}
			require.ErrorIs(t, r.check(l, events), errInvalid)

			for _, p := range tc.phases {
				series := measured(p, tc.groups...)
				if (p == "fault" && (tc.name == scriptLoop || tc.name == scriptAlloc)) || p == "crash" || p == "slow" {
					series[0].OK, series[0].Code6801 = 0, 100
				}
				r.Groups = append(r.Groups, series...)
			}
			require.NoError(t, r.check(l, events))
			for i := range r.Groups {
				if r.Groups[i].Group == "b" || tc.name == scriptTenant {
					r.Groups[i].OK = 98
				}
			}
			require.ErrorIs(t, r.check(l, events), errFailed)
		})
	}
}

func TestStrictTimingBoundaries(t *testing.T) {
	r := report{Scenario: scriptLoop, Groups: append(measured("before", "b"), measured("fault", "b")...)}
	r.Groups[1].P99 = 60
	require.ErrorIs(t, r.unaffected("fault", "b"), errFailed)
	r.Scenario = scriptSlow
	require.NoError(t, r.unaffected("fault", "b"))
	r.Scenario = scriptMedium
	r.Groups[1].P99 = 1000
	require.ErrorIs(t, r.unaffected("fault", "b"), errFailed)
	require.ErrorIs(t, r.rejected("fault", "b", true, true), errFailed)
	r.Groups[1].Code6802 = 100
	require.NoError(t, r.rejected("fault", "b", true, true))
	require.ErrorIs(t, r.rejected("fault", "b", true, false), errFailed)
	l := testLayout(t, killConnector)
	r = report{ID: l.runID, Scenario: l.Name, Valid: true, Devices: l.devices(), LastUp: 121000}
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	require.NoError(t, r.check(l, map[string]int64{"kill": 1000}))
	r.LastUp++
	require.ErrorIs(t, r.check(l, map[string]int64{"kill": 1000}), errFailed)
	r.Valid = false
	require.ErrorIs(t, r.check(l, map[string]int64{"kill": 1000}), errInvalid)
}

func TestPartitionTrendAndDraining(t *testing.T) {
	samples := make([]backlog, 8, 9)
	p := period{"steady", 10000, 18000, true}
	for i := range samples {
		samples[i].MS = int64(10000 + i*1000)
		samples[i].Pending[0] = uint64(i)
		samples[i].Pending[1] = uint64(10 - i)
	}
	require.ErrorIs(t, checkGrowth(samples[:3], "durable"), errInvalid)
	require.ErrorContains(t, checkGrowth(samples, "durable"), "分区 0")
	for i := range samples {
		samples[i].Pending[0] = 0
	}
	require.NoError(t, checkGrowth(samples, "durable"))
	require.Len(t, subset(samples, period{Start: 11000, End: 13000}), 2)
	r := testLayout(t, baseline).record()
	require.NoError(t, r.checkQueues(samples, p))
	samples[0].Pending[1] = 10001
	require.ErrorIs(t, r.checkQueues(samples, p), errFailed)
	r.Scenario = density
	require.ErrorIs(t, r.checkQueues(samples, p), errFailed)
	r.Scenario = scriptSlow
	p.Name = "large"
	samples[0].RetryRatio = .5
	require.NoError(t, r.checkQueues(samples, p))
	samples[0].Paused = true
	require.ErrorIs(t, r.checkQueues(samples, p), errFailed)
	samples[0].RetryRatio = .51
	samples[0].Paused = false
	require.ErrorIs(t, r.checkQueues(samples, p), errFailed)
	r.Scenario = scriptLoop
	require.ErrorIs(t, r.checkQueues(samples, p), errFailed)
	r.Scenario = reconnect
	require.ErrorIs(t, r.checkDrain(samples, 1, 0), errInvalid)
	for ms := int64(18000); ms < 60000; ms += 1000 {
		samples = append(samples, backlog{MS: ms})
	}
	require.ErrorIs(t, r.checkDrain(samples, 0, 69000), errFailed)
	samples = append(samples, backlog{MS: 129000})
	require.NoError(t, r.checkDrain(samples, 0, 69000))
	require.ErrorIs(t, r.checkDrain(samples, 0, 68999), errFailed)
}

func TestJointEvaluation(t *testing.T) {
	ctx := t.Context()
	m := baselineMonitor(t, baselineCounters(1000, 3000), "0.1")
	j := monitorJob(t, baseline, m)
	rpt := report{ID: j.l.runID, Scenario: j.l.Name, Valid: true, Devices: j.l.devices()}
	for i := range 30 {
		rpt.Minutes = append(rpt.Minutes, loadMinute{Phase: "steady", At: int64(i+1) * 60000, Actual: 600000})
	}
	tl := timeline{Phases: []period{{Name: "steady", Start: 1000, End: 3000, Measure: true}, {Name: "drain", Start: 3000, End: 6000}}}
	samples := []backlog{{MS: 1000}, {MS: 1500}, {MS: 2000}, {MS: 2500}}
	require.NoError(t, j.evaluate(ctx, tl, samples, rpt))
	samples[1].Pending[3] = 10001
	require.ErrorIs(t, j.evaluate(ctx, tl, samples, rpt), errFailed)
	require.Error(t, j.repeats())
	for n := 9; n <= 10; n++ {
		require.NoError(t, writeJSON(filepath.Join(j.l.runDir, "verify-downlink.json"), map[string]int{"repeated_ids": n, "repeated_executed_ids": 1}))
		if n == 10 {
			require.NoError(t, j.repeats())
		} else {
			require.ErrorIs(t, j.repeats(), errInvalid)
		}
	}
	at := time.Unix(100, 0)
	events := []circuit{
		{Time: at, Msg: "脚本版本熔断打开"}, {Time: at.Add(5 * time.Minute), Msg: "脚本版本隔离解除"},
	}
	_, ok := resolves(nil)
	require.True(t, ok)
	_, ok = resolves(events[:1])
	require.False(t, ok)
	closed, ok := resolves(events)
	require.True(t, ok)
	require.Equal(t, events[1].Time, closed)
	events[1].Time = events[1].Time.Add(time.Second)
	_, ok = resolves(events)
	require.True(t, ok)
	events[1].Time = events[1].Time.Add(3 * time.Second)
	_, ok = resolves(events)
	require.False(t, ok)
}
