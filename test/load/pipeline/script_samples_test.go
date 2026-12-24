package pipeline

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func scriptReport(name string, p period) report {
	r := report{Scenario: name}
	for group, rate := range scriptRates(name, p.Name) {
		series := measured("before", group)
		for ms := p.Start; ms < p.End; ms += 1000 {
			g := groupResult{Phase: p.Name, Group: group, Expected: int64(rate), OK: int64(rate), Sent: int64(rate), Reply: map[int]int64{735: int64(rate)}}
			if p.Name == "fault" && name == scriptAlloc && group == "a" {
				g.OK = 0
				g.Code6801 = int64(rate)
			}
			r.Seconds = append(r.Seconds, scriptSecond{groupResult: g, At: ms})
		}
		current, err := r.section(p, group)
		if err != nil {
			panic(err)
		}
		r.Groups = append(r.Groups, series[0], current)
	}
	return r
}

func TestScriptSampleRates(t *testing.T) {
	for _, tc := range []struct {
		name, phase string
		rate, total float64
	}{
		{scriptLoop, "fault", 0, 60},
		{scriptAlloc, "fault", 20, 210},
		{scriptDown, "fault", 20, 160},
		{scriptSlow, "slow", 100, 9120},
		{scriptMedium, "cost5", 500, 9520},
		{scriptMedium, "one_processor", 1000, 10020},
		{scriptTenant, "steady", 1000, 10000},
	} {
		t.Run(tc.name+tc.phase, func(t *testing.T) {
			e, _ := virtualFault(t, tc.name)
			p := period{tc.phase, 1000, 11000, true}
			r := scriptReport(tc.name, p)
			require.NoError(t, e.scriptRate(r, p))
			require.InDelta(t, tc.rate/tc.total, e.r.Metrics[p.Name+".a_ratio"], 1e-8)
			r.Groups[1].Sent = 1
			require.ErrorIs(t, e.scriptRate(r, p), errInvalid)
			r.Groups[1].Sent = r.Groups[1].Expected
			r.Groups[1].Reply = nil
			require.ErrorIs(t, e.scriptRate(r, p), errInvalid)
			require.ErrorIs(t, e.scriptRate(report{}, p), errInvalid)
			p.End = p.Start
			require.ErrorIs(t, e.scriptRate(r, p), errInvalid)
		})
	}
}

func TestScriptSecondCodec(t *testing.T) {
	var r report
	require.NoError(t, json.Unmarshal([]byte(`{"seconds":[
	{"phase":"before","group":"b","start_ms":1000,"ok":100,"sent":100,"reply_expected":100,"reply_histogram":{"735":99,"1000":1}},
	{"phase":"before","group":"b","start_ms":2000,"ok":20,"sent":20,"reply_expected":20,"reply_histogram":{"735":19,"900":1}},
	{"phase":"before","group":"b","start_ms":3000,"ok":1,"sent":1,"reply_expected":1,"reply_histogram":{"-1":1}}]}`), &r))
	p := period{"before", 1000, 4000, true}
	g, err := r.section(p, "b")
	require.NoError(t, err)
	require.InDelta(t, math.Pow(1.019, 900)/1e6, g.P99, 1e-5)
	require.EqualValues(t, 121, g.OK)
	p.Start = 3000
	g, err = r.section(p, "b")
	require.NoError(t, err)
	require.Zero(t, g.P99)
	r.Seconds[2].Reply = map[int]int64{-2: 1}
	_, err = r.section(p, "b")
	require.ErrorIs(t, err, errInvalid)
	p.Start = 1000
	r.Seconds[1].At = 2001
	_, err = r.section(p, "b")
	require.ErrorIs(t, err, errInvalid)
}

func scriptMonitor(t *testing.T, value string) monitor {
	t.Helper()
	return promMonitor(t, func(expr, _ string) string {
		if strings.Contains(expr, "consumer_paused") || strings.Contains(expr, "circuit_open") {
			return "0"
		}
		assert.Contains(t, expr, `pool="p0"`)
		return value
	})
}

func TestEachScriptFault(t *testing.T) {
	j := monitorJob(t, scriptAlloc, scriptMonitor(t, "1"))
	ctx := t.Context()
	p := period{"fault", 1000, 541000, true}
	r := scriptReport(scriptAlloc, p)
	require.NoError(t, j.metrics(ctx, timeline{}, r, p))
	for _, part := range allocPhases(p) {
		require.Equal(t, 1.0, j.r.Metrics[part.Name+".execution_failures"])
	}
	for i := range r.Seconds {
		s := &r.Seconds[i]
		if s.Group == "b" && s.At >= 181000 && s.At < 184000 {
			s.Reply = map[int]int64{1000: 20}
		}
	}
	// 三秒慢样本在整个九分钟中不足 1%，在 regex 窗口却超过 1%。
	require.NoError(t, j.controls(r, p, "b", "c"))
	require.ErrorIs(t, j.faultSamples(ctx, r, p), errFailed)
	r = scriptReport(scriptAlloc, p)
	for i := range r.Seconds {
		s := &r.Seconds[i]
		if s.Group == "a" {
			s.Code6801--
			require.ErrorIs(t, j.faultSamples(ctx, r, p), errFailed)
			s.Code6801++
			break
		}
	}
	j.monitor = scriptMonitor(t, "0")
	require.ErrorIs(t, j.faultSamples(ctx, r, p), errInvalid)
	require.ErrorIs(t, j.controls(report{}, p, "b"), errInvalid)
	r.Seconds = nil
	require.ErrorIs(t, j.controls(r, p, "b"), errInvalid)
}

func TestPoolStopWindowAndSlowCause(t *testing.T) {
	ctx := t.Context()
	p := period{"fault", 1000, 601000, true}
	j := monitorJob(t, scriptDown, scriptMonitor(t, "1"))
	r := scriptReport(scriptDown, period{"fault", 1000, 611000, true})
	require.ErrorIs(t, j.downSamples(ctx, r, p), errInvalid)
	j.r.Events = map[string]int64{"pool_stopped": 10100, "pool_restore": 610100, "pool_ready": 611000}
	require.NoError(t, j.metrics(ctx, timeline{}, r, p))
	for i := range r.Seconds {
		s := &r.Seconds[i]
		if s.Group == "d" && s.At == 609000 {
			s.OK--
		}
	}
	require.ErrorIs(t, j.downSamples(ctx, r, p), errFailed)
	p.Name = "slow"
	require.NoError(t, j.slowPressure(ctx, p))
	j.monitor = scriptMonitor(t, "0")
	require.ErrorIs(t, j.slowPressure(ctx, p), errInvalid)
	p.Name = "large"
	require.NoError(t, j.slowPressure(ctx, p))
	j.monitor = promMonitor(t, func(string, string) string { return "1" })
	require.ErrorIs(t, j.slowPressure(ctx, p), errFailed)
}

func TestQueueCoverage(t *testing.T) {
	p := period{"fault", 1000, 541000, true}
	r := testLayout(t, scriptAlloc).record()
	rows := make([]backlog, 108)
	for i := range rows {
		rows[i].MS = p.Start + int64(i)*5000
	}
	require.NoError(t, r.queues(rows, p))
	for i := 58; i < 72; i++ {
		rows[i].Pending[1] = 3
	}
	require.ErrorContains(t, r.queues(rows, p), "regex")
	require.ErrorIs(t, r.queues(rows[2:], p), errInvalid)
	rows[40].MS += 2000
	require.ErrorIs(t, r.queues(rows, p), errInvalid)
	r.Scenario = scriptDown
	r.Events["pool_stopped"] = 11000
	require.ErrorIs(t, r.queues(rows, p), errInvalid)
	for i := range rows {
		rows[i].MS = p.Start + int64(i)*5000
		rows[i].Pending[1] = uint64(max(0, i-54))
	}
	require.ErrorIs(t, checkGrowth(rows, "queue"), errFailed)
	for i := range rows {
		rows[i].Pending[1] = 30
	}
	for _, i := range []int{0, 27, 54, 81} {
		rows[i].Pending[1] = uint64(i / 27)
	}
	require.NoError(t, checkGrowth(rows, "queue"))
}

func TestVersionMustAdvance(t *testing.T) {
	e, m := timedFault(t, scriptMedium)
	vs, err := e.containers.replicas(t.Context(), "processor", 2)
	require.NoError(t, err)
	require.ErrorIs(t, e.containers.stopped(t.Context(), vs), errInvalid)
	at := e.clk.Now()
	require.ErrorIs(t, e.hold(t.Context(), vs, "stop", "late", at.Add(-time.Second), time.Minute), errInvalid)
	for _, v := range m.states {
		require.True(t, v.Running)
	}
}
