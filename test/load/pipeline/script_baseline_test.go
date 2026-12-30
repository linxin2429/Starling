package pipeline

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func baselineMonitor(t *testing.T, rows []scriptSeries, latency string) monitor {
	t.Helper()
	return testMonitor(t, func(w http.ResponseWriter, req *http.Request) {
		expr := req.URL.Query().Get("query")
		data := map[string]any{"resultType": "matrix", "result": rows}
		if strings.HasPrefix(expr, "histogram_quantile(") {
			data["resultType"] = "vector"
			data["result"] = []any{map[string]any{"value": []any{123, latency}}}
		} else {
			assert.Contains(t, expr, `job="script"`)
			for _, name := range []string{scriptFailures, scriptRejections, scriptOpened, scriptExecutions} {
				assert.Contains(t, expr, name)
			}
		}
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": data}))
	})
}

// 历史非零计数不影响稳态。模拟全部透传请求都落到 p1。
func baselineCounters(start, end int64) []scriptSeries {
	rows := make([]scriptSeries, 0, 4*9)
	for i := range 4 {
		for _, key := range [][2]string{
			{scriptFailures, "timeout"},
			{scriptFailures, "batch_budget"},
			{scriptRejections, "circuit_open"},
			{scriptRejections, "compile_failed"},
			{scriptRejections, "tenant_busy"},
			{scriptRejections, "overloaded"},
			{scriptOpened, ""},
			{scriptExecutions, ""},
			{scriptFailures, "exception"},
		} {
			var s scriptSeries
			s.Metric.Name, s.Metric.Reason = key[0], key[1]
			s.Metric.Instance = fmt.Sprintf("script-%d", i)
			s.Metric.Pool = fmt.Sprintf("p%d", i/2)
			for at := start - 500; at < end+15000; at += 15000 {
				n := 7
				if at > start && (key[0] == scriptExecutions && i >= 2 || key[1] == "exception") {
					n++
				}
				s.Values = append(s.Values, []json.RawMessage{
					json.RawMessage(strconv.FormatFloat(float64(at)/1000, 'f', 3, 64)),
					json.RawMessage(strconv.Quote(strconv.Itoa(n))),
				})
			}
			rows = append(rows, s)
		}
	}
	return rows
}

func TestScriptBaseline(t *testing.T) {
	p := period{"steady", 10000, 40000, true}
	for _, name := range []string{baseline, singleBaseline, density} {
		t.Run(name, func(t *testing.T) {
			m := baselineMonitor(t, baselineCounters(p.Start, p.End), "0.1")
			j := monitorJob(t, name, m)
			require.NoError(t, j.metrics(t.Context(), timeline{}, report{}, p))
			require.InDelta(t, 0.1, j.r.Metrics["steady.latest_p99_seconds"], 0.001)
			require.EqualValues(t, 2, j.r.Metrics["steady.script_executions"])
			for _, key := range []string{"timeout", "batch_budget", "rejections", "circuit_open"} {
				require.Contains(t, j.r.Metrics, "steady.script_"+key)
			}
		})
	}
	for _, name := range []string{smallBaseline, columnSets} {
		j := monitorJob(t, name, baselineMonitor(t, nil, "0.1"))
		require.NoError(t, j.metrics(t.Context(), timeline{}, report{}, p))
		require.NotContains(t, j.r.Metrics, "steady.script_executions")
	}
	j := monitorJob(t, baseline, baselineMonitor(t, nil, "1.1"))
	err := j.metrics(t.Context(), timeline{}, report{}, p)
	require.ErrorIs(t, err, errFailed)
	require.ErrorIs(t, err, errInvalid)
	p.Name = "warmup"
	require.NoError(t, j.metrics(t.Context(), timeline{}, report{}, p))
}

func TestScriptBaselineFailures(t *testing.T) {
	p := period{"steady", 10000, 40000, true}
	keys := []string{"timeout", "batch_budget", "rejections", "rejections", "rejections", "rejections", "circuit_open"}
	for i, key := range keys {
		t.Run(key, func(t *testing.T) {
			rows := baselineCounters(p.Start, p.End)
			// 增量只出现在稳态结束后的首次抓取，必须被纳入核对。
			rows[i].Values[3][1] = json.RawMessage(`"8"`)
			j := monitorJob(t, singleBaseline, baselineMonitor(t, rows, "0.1"))
			require.ErrorIs(t, j.metrics(t.Context(), timeline{}, report{}, p), errFailed)
			require.EqualValues(t, 1, j.r.Metrics["steady.script_"+key])
		})
	}
}

func TestScriptBaselineIncomplete(t *testing.T) {
	p := period{"steady", 10000, 40000, true}
	for _, tc := range []struct {
		name   string
		change func([]scriptSeries) []scriptSeries
	}{
		{"empty", func([]scriptSeries) []scriptSeries { return nil }},
		{"missing", func(s []scriptSeries) []scriptSeries { return s[1:] }},
		{"duplicate", func(s []scriptSeries) []scriptSeries { return append(s, s[1]) }},
		{"wrong_pool", func(s []scriptSeries) []scriptSeries { s[0].Metric.Pool = "p1"; return s }},
		{"gap", func(s []scriptSeries) []scriptSeries {
			s[0].Values = append(s[0].Values[:1], s[0].Values[2:]...)
			return s
		}},
		{"no_start", func(s []scriptSeries) []scriptSeries { s[0].Values = s[0].Values[1:]; return s }},
		{"no_end", func(s []scriptSeries) []scriptSeries { s[0].Values = s[0].Values[:3]; return s }},
		{"reset", func(s []scriptSeries) []scriptSeries { s[0].Values[2][1] = json.RawMessage(`"0"`); return s }},
		{"nan", func(s []scriptSeries) []scriptSeries { s[0].Values[2][1] = json.RawMessage(`"NaN"`); return s }},
		{"bad_sample", func(s []scriptSeries) []scriptSeries { s[0].Values[2] = nil; return s }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := tc.change(baselineCounters(p.Start, p.End))
			j := monitorJob(t, baseline, baselineMonitor(t, rows, "0.1"))
			err := j.metrics(t.Context(), timeline{}, report{}, p)
			require.ErrorIs(t, err, errInvalid)
			require.NotErrorIs(t, err, errFailed)
		})
	}
}

func TestScriptBaselineWithoutExecutions(t *testing.T) {
	p := period{"steady", 10000, 40000, true}
	rows := baselineCounters(p.Start, p.End)
	for i := range rows {
		if rows[i].Metric.Name == scriptExecutions {
			for _, v := range rows[i].Values {
				v[1] = json.RawMessage(`"0"`)
			}
		}
	}
	r := &record{Metrics: map[string]float64{}}
	require.ErrorIs(t, r.checkScriptBaseline(p, rows), errInvalid)
	rows[5].Values[3][1] = json.RawMessage(`"8"`)
	require.ErrorIs(t, r.checkScriptBaseline(p, rows), errFailed)
}

func TestScriptBaselineRequiresMatrix(t *testing.T) {
	m := promMonitor(t, func(string, string) string { return "0" })
	j := monitorJob(t, baseline, m)
	require.ErrorIs(t, j.scriptBaseline(t.Context(), period{}), errInvalid)
	p := period{"steady", 10000, 40000, true}
	require.ErrorIs(t, j.scriptBaseline(t.Context(), p), errInvalid)
	j.monitor = testMonitor(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	require.ErrorContains(t, j.scriptBaseline(t.Context(), p), "HTTP 503")
}
