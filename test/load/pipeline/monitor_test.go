package pipeline

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func testMonitor(t *testing.T, api http.HandlerFunc) monitor {
	t.Helper()
	s := httptest.NewServer(api)
	t.Cleanup(s.Close)
	return monitor{prom: s.URL, alerts: s.URL, client: s.Client(), clk: clock.NewFake(time.Unix(123, 0))}
}

func promMonitor(t *testing.T, v func(string, string) string) monitor {
	t.Helper()
	return testMonitor(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/v1/query", r.URL.Path)
		values := r.URL.Query()
		_, err := io.WriteString(w, `{"status":"success","data":{"result":[{"value":[123,"`+
			v(values.Get("query"), values.Get("time"))+`"]}]}}`)
		assert.NoError(t, err)
	})
}

func TestCounterResetAndFractionalBoundaries(t *testing.T) {
	start := time.Unix(110, 0)
	m := testMonitor(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.URL.Query().Get("query"), "[40000ms]")
		_, err := io.WriteString(w, `{"status":"success","data":{"result":[
  {"metric":{"instance":"p1"},"values":[[105,"4"],[110,"5"],[110.01,"8"],[115,"2"],[120,"4"]]},
  {"metric":{"instance":"p2"},"values":[[105,"1"],[115,"2"]]}]}}`)
		assert.NoError(t, err)
	})
	result, err := m.degraded(t.Context(), start, start.Add(10*time.Second))
	require.NoError(t, err)
	require.Equal(t, "scheduler=8,quota=8,product_config=8,session_read=8", result)
}

func TestNoMissingMetricsAsZero(t *testing.T) {
	for _, body := range []string{
		`{"status":"error"}`, `{"status":"success","data":{"result":[]}}`,
		`{"status":"success","data":{"result":[{"value":[1,"NaN"]}]}}`,
		`{"status":"success","data":{"result":[{"value":[1,"+Inf"]}]}}`,
		`{"status":"success","data":{"result":[{"value":[1,"no"]}]}}`,
	} {
		m := testMonitor(t, func(w http.ResponseWriter, _ *http.Request) {
			_, err := io.WriteString(w, body)
			assert.NoError(t, err)
		})
		_, err := m.query(t.Context(), "up", time.Time{})
		require.ErrorIs(t, err, errInvalid)
	}
	for _, raw := range []string{`[]`, `[[1,"7"]]`, `[[0,"-1"]]`, `[[1]]`, `[[0,"1"],[1,"x"]]`} {
		var samples [][]json.RawMessage
		require.NoError(t, json.Unmarshal([]byte(raw), &samples))
		_, err := counterDelta(samples, time.Unix(0, 0), time.Unix(1, 0))
		require.ErrorIs(t, err, errInvalid)
	}
	m, err := localMonitor(clock.Real())
	require.NoError(t, err)
	_, err = m.phase(t.Context(), period{}, "up")
	require.ErrorIs(t, err, errInvalid)
	t.Setenv("IOT_PROMETHEUS_PORT", "99999")
	_, err = localMonitor(clock.Real())
	require.Error(t, err)
}

func TestOnlyRequestedSilences(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(strconv.FormatBool(fail), func(t *testing.T) {
			var created, removed atomic.Int64
			m := testMonitor(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					want := fmt.Sprintf("/api/v2/silence/%d", removed.Add(1))
					assert.Equal(t, want, r.URL.Path)
					w.WriteHeader(http.StatusOK)
					return
				}
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/api/v2/silences", r.URL.Path)
				var input struct {
					Matchers         []matcher
					StartsAt, EndsAt time.Time
				}
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&input))
				assert.Equal(t, 2*time.Hour, input.EndsAt.Sub(input.StartsAt))
				n := created.Add(1)
				switch n {
				case 1:
					assert.Equal(t, []matcher{{"alertname", "IotCommandReplyUnmatchedSpike", false, true}}, input.Matchers)
				case 2:
					assert.Equal(t, []matcher{{"alertname", "IotMqStreamBufferLow", false, true}, {"stream", "AUDIT", false, true}}, input.Matchers)
					if fail {
						w.WriteHeader(http.StatusBadGateway)
						return
					}
				default:
					t.Error("unexpected silence")
				}
				_, err := fmt.Fprintf(w, `{"silenceID":"%d"}`, n)
				assert.NoError(t, err)
			})
			ids, err := m.silence(t.Context(), "baseline-test")
			if fail {
				require.Error(t, err)
				require.Len(t, ids, 1)
			} else {
				require.NoError(t, err)
				require.Len(t, ids, 2)
			}
			require.NoError(t, m.unsilence(t.Context(), ids))
			require.EqualValues(t, len(ids), removed.Load())
		})
	}
}

func monitorJob(t *testing.T, name string, m monitor) *job {
	t.Helper()
	l := testLayout(t, name)
	return &job{l: l, prepared: prepared{users: accounts{"a": {Pool: "p0"}}}, monitor: m, clk: m.clk, r: l.record()}
}

func TestPhaseMetrics(t *testing.T) {
	ctx := t.Context()
	before := period{"before", 1000, 2000, true}
	cost := period{"cost2", 2000, 3000, true}
	m := promMonitor(t, func(expr, at string) string {
		assert.Contains(t, expr, "[1000ms]")
		switch {
		case strings.Contains(expr, "histogram_quantile"):
			return "0.1"
		case strings.Contains(expr, "grpc_server_handling_seconds"):
			return "102"
		case strings.Contains(expr, "duration_seconds_count"):
			return "100"
		case strings.Contains(expr, "duration_seconds_sum"):
			assert.Contains(t, expr, `pool="p0"`)
			if at == time.Unix(2, 0).UTC().Format(time.RFC3339Nano) {
				return "0.1"
			}
			return "0.19"
		default:
			return "0"
		}
	})
	j := monitorJob(t, scriptMedium, m)
	r := report{Groups: []groupResult{{Group: "a", Phase: "cost2", Expected: 90}, {Group: "b", Phase: "cost2", Expected: 10, OK: 10}}}
	tl := timeline{Phases: []period{before, cost}}
	require.NoError(t, j.metrics(ctx, tl, r, cost))
	require.InDelta(t, 1.8, j.r.Metrics["cost2.target_exec_ms"], 0.01)
	require.NoError(t, j.p99(ctx, before))
	require.NoError(t, j.tenant(ctx, before))
	require.NoError(t, j.tenant(ctx, period{"steady", 1000, 2000, true}))
	r.Groups[0].Code6802 = 1
	require.ErrorIs(t, j.metrics(ctx, tl, r, cost), errInvalid)
}

func TestMetricsRejectExceededLimits(t *testing.T) {
	ctx := t.Context()
	m := promMonitor(t, func(string, string) string { return "1" })
	j := monitorJob(t, scriptTenant, m)
	p := period{"steady", 1000, 2000, true}
	require.ErrorIs(t, j.p99(ctx, p), errFailed)
	require.ErrorIs(t, j.tenant(ctx, p), errFailed)
	require.ErrorIs(t, j.zero(ctx, p, "sample"), errFailed)
	r := report{Groups: []groupResult{{Group: "a", Phase: "steady", Expected: 1}}}
	require.ErrorIs(t, j.metrics(ctx, timeline{}, r, p), errInvalid)
	p.Name = "fault"
	j.l.Name = scriptAlloc
	require.ErrorIs(t, j.metrics(ctx, timeline{}, r, p), errFailed)
	p.Name = "crash"
	require.ErrorIs(t, j.metrics(ctx, timeline{}, r, p), errInvalid)
}

func TestOutageRequiresContinuousService(t *testing.T) {
	ctx := t.Context()
	start := time.Unix(200, 0)
	for _, tc := range []struct {
		series, value string
		want          error
	}{
		{"none", "0", nil},
		{"circuit_state", "0", errInvalid},
		{"up{service", "1", errInvalid},
		{"device-status", "0", errFailed},
		{"command_results", "0", errFailed},
		{"writer-latest", "0", errFailed},
	} {
		t.Run(tc.series, func(t *testing.T) {
			m := promMonitor(t, func(query, _ string) string {
				if strings.Contains(query, "resets(") {
					return "0"
				}
				if strings.Contains(query, tc.series) {
					return tc.value
				}
				return "2"
			})
			j := monitorJob(t, outage, m)
			require.ErrorIs(t, j.outageMetrics(ctx), errInvalid)
			j.r.event("adapter_stop", start)
			j.r.event("adapter_resume", start.Add(30*time.Minute))
			j.r.event("adapter_ready", start.Add(30*time.Minute))
			cut := period{"outage", start.UnixMilli(), start.Add(30 * time.Minute).UnixMilli(), true}
			recovery := cut
			recovery.End += 15 * time.Minute.Milliseconds()
			require.ErrorIs(t, j.outageServices(ctx, cut, recovery), tc.want)
			if tc.series == "none" {
				require.ErrorIs(t, j.outageMetrics(ctx), errInvalid, "仅有其他服务指标，未收集写入投递证据")
				j.l.Name = columnSets
				require.NoError(t, j.outageServices(ctx, cut, recovery))
			}
		})
	}
}

func TestQueryMetricLocalOnly(t *testing.T) {
	m := promMonitor(t, func(expr, at string) string {
		assert.Equal(t, "up", expr)
		assert.Empty(t, at)
		return "1"
	})
	t.Setenv("IOT_PROMETHEUS_PORT", strings.TrimPrefix(m.prom, "http://127.0.0.1:"))
	got, err := QueryMetric(t.Context(), "up", time.Time{})
	require.NoError(t, err)
	require.Equal(t, 1.0, got)
}
