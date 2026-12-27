package pipeline

import (
	"encoding/json"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writerScrapes(win period, resume time.Time, events bool) writerTable {
	table := writerTable{}
	set := func(k writerMetric, at int64, value float64) {
		if table[k] == nil {
			table[k] = map[int64]float64{}
		}
		table[k][at] = value
	}
	for i, host := range []string{"n1", "n2"} {
		for at := win.Start - 10000 + int64(i)*1000; at < win.End+30000; at += 15000 {
			set(writerMetric{Name: "up", Instance: host}, at, 1)
			set(writerMetric{Name: processStart, Instance: host}, at, 500)
			var paused float64
			if at > win.Start+10000 && at < resume.UnixMilli()+30000 {
				paused = 1
			}
			set(writerMetric{Name: writerStateMetric, Instance: host}, at, 2*paused)
			for _, consumer := range []string{tdWriter, traceWriter, []string{cmdWriter, tslWriter}[i]} {
				set(writerMetric{pauseMetric, host, consumer, ""}, at, paused)
			}
			if !events {
				continue
			}
			if at > win.Start+10000 && i == 0 {
				for _, name := range []string{tdWriter, traceWriter, cmdWriter} {
					set(writerMetric{handledMetric, host, name, "nak"}, at, 1)
				}
			}
			if at > resume.UnixMilli()+30000 && i == 1 {
				set(writerMetric{retryMetric, host, tdWriter, ""}, at, 1)
			}
			if i == 0 {
				n := float64(7)
				if at > resume.UnixMilli()+30000 {
					n++
				}
				set(writerMetric{retryMetric, host, cmdWriter, ""}, at, n)
			}
		}
	}
	return table
}

func matrixMonitor(t *testing.T, table writerTable) monitor {
	t.Helper()
	return testMonitor(t, func(w http.ResponseWriter, r *http.Request) {
		expr := r.URL.Query().Get("query")
		if !strings.HasSuffix(expr, "ms]") {
			value := "2"
			if strings.Contains(expr, "resets(") {
				value = "0"
			}
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{
				"result": []any{map[string]any{"value": []any{123, value}}},
			}}))
			return
		}
		var rows []writerSeries
		for key, points := range table {
			if !strings.Contains(expr, key.Name) {
				continue
			}
			row := writerSeries{Metric: key}
			for _, at := range slices.Sorted(maps.Keys(points)) {
				row.Values = append(row.Values, [2]json.RawMessage{
					json.RawMessage(strconv.FormatFloat(float64(at)/1000, 'f', 3, 64)),
					json.RawMessage(strconv.Quote(strconv.FormatFloat(points[at], 'f', 0, 64))),
				})
			}
			rows = append(rows, row)
		}
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{
			"resultType": "matrix", "result": rows,
		}}))
	})
}

func TestWriterMetricCrosscheck(t *testing.T) {
	for _, events := range []bool{false, true} {
		p, win, resume := validEvidence()
		if !events {
			p.NAK, p.ACK, p.Evictions = nil, nil, nil
		}
		j := monitorJob(t, outage, matrixMonitor(t, writerScrapes(win, resume, events)))
		p.ID = j.l.runID
		file := filepath.Join(j.l.runDir, "writer-outage.json")
		require.NoError(t, writeJSON(file, p))
		j.r.event("adapter_stop", time.UnixMilli(win.Start))
		j.r.event("adapter_resume", resume)
		j.r.event("adapter_ready", resume.Add(time.Second))
		require.ErrorIs(t, j.outageMetrics(t.Context()), errInvalid)
		j.r.event("adapter_freeze", time.UnixMilli(win.Start))
		require.NoError(t, j.outageMetrics(t.Context()))
		require.FileExists(t, filepath.Join(j.l.runDir, "writer-metrics.json"))
		require.Equal(t, float64(len(p.NAK)), j.r.Metrics["outage.nak"])
		require.Equal(t, float64(len(p.ACK)), j.r.Metrics["outage.redelivered"])
		require.Equal(t, float64(len(p.NAK)-len(p.ACK)), j.r.Metrics["outage.trace_evicted"])
		p.ID = "other-run"
		require.NoError(t, writeJSON(file, p))
		require.ErrorIs(t, j.writerRetries(t.Context(), win), errInvalid)
	}
}

func TestWriterMetricAnomalies(t *testing.T) {
	proof, win, resume := validEvidence()
	counts, err := proof.check(win, resume)
	require.NoError(t, err)
	up := writerMetric{Name: "up", Instance: "n1"}
	started := writerMetric{Name: processStart, Instance: "n1"}
	state := writerMetric{Name: writerStateMetric, Instance: "n1"}
	paused := writerMetric{pauseMetric, "n1", tdWriter, ""}
	retry := writerMetric{retryMetric, "n1", cmdWriter, ""}
	nak := writerMetric{handledMetric, "n1", tdWriter, "nak"}
	at := win.Start + 125000
	last := win.End + 5000
	for _, tc := range []struct {
		name  string
		alter func(writerTable)
		want  error
	}{
		{"empty", func(w writerTable) { clear(w) }, errInvalid},
		{"missing-up", func(w writerTable) { delete(w, up) }, errInvalid},
		{"missing-sample", func(w writerTable) { delete(w[up], at) }, errInvalid},
		{"down", func(w writerTable) { w[up][at] = 0 }, errInvalid},
		{"restarted", func(w writerTable) { w[started][at]++ }, errInvalid},
		{"missing-first", func(w writerTable) { delete(w[up], win.Start-10000) }, errInvalid},
		{"missing-last", func(w writerTable) { delete(w[up], last); delete(w[up], last+15000) }, errInvalid},
		{"missing-gate", func(w writerTable) { delete(w, paused) }, errInvalid},
		{"missing-pause", func(w writerTable) { delete(w[paused], at) }, errInvalid},
		{"pull-active", func(w writerTable) { w[paused][at] = 0 }, errFailed},
		{"missing-circuit", func(w writerTable) { delete(w[state], at) }, errInvalid},
		{"premature-close", func(w writerTable) { w[state][at] = 0 }, errFailed},
		{"no-recovery", func(w writerTable) { w[state][last] = 2 }, errFailed},
		{"counter-offset", func(w writerTable) { w[retry][at+1] = 7 }, errInvalid},
		{"counter-baseline-gap", func(w writerTable) {
			delete(w[retry], win.Start-10000)
			w[retry][win.Start-25000] = 7
			w[up][win.Start-25000] = 1
		}, errInvalid},
		{"counter-gap", func(w writerTable) { delete(w[retry], at) }, errInvalid},
		{"counter-reset", func(w writerTable) { w[retry][at] = 5 }, errInvalid},
		{"retry-while-paused", func(w writerTable) { w[retry][at]++ }, errFailed},
		{"retry-unmatched", func(w writerTable) { w[retry][last]++ }, errFailed},
		{"nak-unmatched", func(w writerTable) { delete(w, nak) }, errFailed},
		{"late-nak", func(w writerTable) { w[nak][at]++ }, errFailed},
		{"term", func(w writerTable) {
			w[writerMetric{handledMetric, "n1", traceWriter, "term"}] = map[int64]float64{last: 1}
		}, errFailed},
		{"dlq", func(w writerTable) {
			w[writerMetric{handledMetric, "n1", tdWriter, "dlq"}] = map[int64]float64{last: 1}
		}, errFailed},
		{"new-instance", func(w writerTable) { w[writerMetric{retryMetric, "n3", tdWriter, ""}] = map[int64]float64{last: 1} }, errInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := writerScrapes(win, resume, true)
			tc.alter(table)
			require.ErrorIs(t, table.validate(win, resume.UnixMilli(), counts), tc.want)
		})
	}
}

func TestWriterMatrixMalformed(t *testing.T) {
	for _, raw := range []string{`[]`, `[[1,"NaN"]]`, `[[1,"+Inf"]]`, `[[1,"-1"]]`, `[[1,"1"],[1,"1"]]`, `[[1,1]]`} {
		row := writerSeries{Metric: writerMetric{Instance: "n1", Name: "up"}}
		require.NoError(t, json.Unmarshal([]byte(raw), &row.Values))
		_, err := writerSamples([]writerSeries{row})
		require.ErrorIs(t, err, errInvalid)
	}
}
