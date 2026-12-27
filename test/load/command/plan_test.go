package main

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestSchedule(t *testing.T) {
	start := time.Unix(1740801600, 0)
	full := schedule(start, false)
	require.Equal(t, []stage{
		{"sync", 100, time.Minute, start},
		{"steady", 100, 30 * time.Minute, start.Add(65 * time.Second)},
		{"peak", 1000, 5 * time.Minute, start.Add(1870 * time.Second)},
		{"timeout", 32, time.Minute, start.Add(2175 * time.Second)},
	}, full)
	for _, s := range full {
		require.Equal(t, s.Start, s.at(0))
		require.True(t, s.at(s.count()-1).Before(s.end()))
		require.Equal(t, s.end(), s.at(s.count()))
		require.LessOrEqual(t, s.Rate/clients, 125)
		require.Zero(t, s.count()%clients)
		if s.Name == "steady" || s.Name == "peak" {
			for k := range clients {
				mix := map[string]int{}
				for i := range 5 {
					mix[s.method(i*clients+k)]++
				}
				require.Equal(t, map[string]int{"set": 3, "slow": 1, "echo": 1}, mix)
			}
		}
	}
	for _, s := range schedule(start, true) {
		require.Equal(t, 80, s.count())
		require.Equal(t, 5*time.Second, s.Duration)
	}
}

func TestQuantiles(t *testing.T) {
	require.Equal(t, latency{}, quantiles(nil))
	require.Equal(t, latency{1, 0.033, 0.033, 0.033}, quantiles([]int64{33}))
	v := make([]int64, 1000)
	for i := range v {
		v[i] = int64(len(v)-i) * 1000
	}
	require.Equal(t, latency{1000, 990, 999, 1000}, quantiles(v))
}

func TestSummarize(t *testing.T) {
	for _, tt := range []struct {
		name, phase string
		data        []outcome
		fail        bool
	}{
		{"立即应答", "sync", []outcome{{"echo", 299999, ""}}, false},
		{"时延达到上限", "sync", []outcome{{"echo", 300000, ""}}, true},
		{"缺少请求", "sync", nil, true},
		{"漏发", "sync", []outcome{{Problem: "late"}}, true},
		{"客户端失败", "sync", []outcome{{"echo", 1, "transport"}}, true},
		{"缺少同步样本", "sync", []outcome{{"slow", 0, ""}}, true},
		{"多余的空行", "sync", []outcome{{"echo", 1, ""}, {}}, true},
		{"超时准确", "timeout", []outcome{{"count", 30199999, ""}}, false},
		{"过早超时", "timeout", []outcome{{"count", 29800000, ""}}, true},
		{"过晚超时", "timeout", []outcome{{"count", 30200000, ""}}, true},
		{"错误超时", "timeout", []outcome{{"set", 30000000, ""}}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := stage{Name: tt.phase, Rate: 1, Duration: time.Second}
			m, err := summarize(s, tt.data)
			if tt.fail {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, m.All, m.RPC)
			require.Equal(t, m.Planned, m.Requests)
			require.Empty(t, m.Failures)
		})
	}
}

func TestWaitUntil(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		then := clk.Now().Add(time.Minute)
		require.NoError(t, waitUntil(ctx, clk, then))
		require.Equal(t, then, clk.Now())
		cancel()
		require.ErrorIs(t, waitUntil(ctx, clk, then.Add(time.Minute)), context.Canceled)
		require.ErrorIs(t, waitUntil(ctx, clk, then), context.Canceled)
	})
}

func quickExperiment() *experiment {
	e := &experiment{fleet: &devices{}, result: report{Quick: true}}
	e.stages = schedule(time.Unix(1740801600, 0), true)
	for i := range e.batches {
		e.batches[i] = make(batch)
	}
	for _, s := range e.stages {
		for i := range s.count() {
			o := outcome{Method: s.method(i), ElapsedUS: 10000}
			if o.Method == "count" {
				o.ElapsedUS = 30000000
			}
			b := e.batches[i%clients]
			b[s.Name] = append(b[s.Name], o)
		}
	}
	e.result.Terminal = records{Total: 320, Successful: 240, Timeout: 80, Audited: 320}
	e.fleet.executed.Store(320)
	return e
}

func TestEvaluate(t *testing.T) {
	e := quickExperiment()
	require.NoError(t, e.evaluate())
	require.False(t, e.result.Acceptance)
	require.Len(t, e.result.Phases, 4)
	require.Equal(t, map[string]int{"set": 48, "slow": 16, "echo": 16}, e.result.Phases[1].Methods)
	require.Equal(t, 16, e.result.Phases[1].RPC.Count)
	require.Equal(t, int64(320), e.result.Executed)
	for name, breakIt := range map[string]func(*experiment){
		"审计缺失":  func(e *experiment) { e.result.Terminal.Audited-- },
		"审计重复":  func(e *experiment) { e.result.Terminal.RepeatedAudits++ },
		"未执行":   func(e *experiment) { e.fleet.executed.Add(-1) },
		"设备重复":  func(e *experiment) { e.fleet.repeated.Add(1) },
		"漏发":    func(e *experiment) { delete(e.batches[0], "steady") },
		"未发生重连": func(e *experiment) { e.result.Quick = false },
	} {
		t.Run(name, func(t *testing.T) {
			e := quickExperiment()
			breakIt(e)
			require.Error(t, e.evaluate())
			require.False(t, e.result.Acceptance)
		})
	}
}

func TestLocalGuardAndReport(t *testing.T) {
	t.Setenv("IOT_TEST_SUITE", "")
	require.Error(t, execute(t.Context(), []string{"quick"}))
	t.Setenv("IOT_TEST_SUITE", "load")
	t.Setenv("IOT_LOAD_PROJECT", "daily")
	for _, arg := range [][]string{nil, {"other"}, {"full"}, {"quick"}} {
		require.Error(t, execute(t.Context(), arg))
	}
	e := quickExperiment()
	require.NoError(t, save(t.TempDir(), "report.json", e.result))
	require.Error(t, save(t.TempDir(), "failure.json", errors.New))
}
