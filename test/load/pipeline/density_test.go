package pipeline

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestConnectorDensityScenario(t *testing.T) {
	t.Setenv("IOT_LOAD_CONNECTOR1_MQTT_PORT", "24465")
	const name = "p2-connector-density"
	l := testLayout(t, name)
	require.Equal(t, name, l.Name)
	require.Equal(t, []string{"tcp://127.0.0.1:24465"}, l.Targets)
	require.Equal(t, []string{"load_a", "load_b"}, l.Tenants)
	require.Equal(t, 100000, l.devices())
	require.Equal(t, testLayout(t, baseline).Groups, l.Groups)
	require.Error(t, l.setSteady(10*time.Minute))
	require.True(t, trackQueues(name))
	require.Equal(t, []string{"uplink", "downlink"}, verifyKinds(name))
	raw, err := os.ReadFile(l.scenarioPath())
	require.NoError(t, err)
	var doc struct {
		Connect, Load, Downlink struct{ Rate int }
		Phases                  []struct {
			Name     string
			Duration time.Duration
			Measure  bool
		}
	}
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	require.Equal(t, 375, doc.Connect.Rate)
	require.Equal(t, 10000, doc.Load.Rate)
	require.Equal(t, 100, doc.Downlink.Rate)
	require.Len(t, doc.Phases, 3)
	require.Equal(t, "steady", doc.Phases[1].Name)
	require.Equal(t, 30*time.Minute, doc.Phases[1].Duration)
	require.True(t, doc.Phases[1].Measure)
}

func TestConnectorDensityEvidence(t *testing.T) {
	l := testLayout(t, "p2-connector-density")
	r := report{ID: l.runID, Valid: true, Scenario: l.Name, Devices: l.devices(), Connected: l.devices()}
	for i := range 30 {
		r.Minutes = append(r.Minutes, loadMinute{Phase: "steady", At: 12345 + int64(i)*60000, Actual: 600000, Commands: 6000})
	}
	for _, g := range l.Groups {
		n := int64(g.Count) * 180
		r.Groups = append(r.Groups, groupResult{
			Phase: "steady", Group: g.Name,
			Sent: n * 99 / 100, Acked: n * 99 / 100, Expected: n * 97 / 100, OK: n * 97 / 100,
		})
	}
	require.NoError(t, r.check(l, nil))
	saved := r.Groups[0]
	r.Groups[0] = groupResult{Phase: "steady", Group: saved.Group, Sent: 100, Acked: 100, Expected: 97, OK: 97}
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	r.Groups[0] = saved
	r.Groups[0].Expected, r.Groups[0].OK = saved.Sent/2, saved.Sent/2
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	r.Groups[0] = saved
	r.Connected--
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	r.Connected++
	r.Groups[0].Acked--
	require.ErrorIs(t, r.check(l, nil), errFailed)
	r.Groups[0].Acked++
	r.Groups[0].OK--
	require.ErrorIs(t, r.check(l, nil), errFailed)
	r.Groups[0].OK++
	r.Minutes[0].Actual = 0
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	r.Minutes[0].Actual = 600000
	r.Minutes[0].Commands = 5939
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	r.Minutes[0].Commands = 6000
	r.Groups = r.Groups[1:]
	require.ErrorIs(t, r.check(l, nil), errInvalid)
}

func TestDensityProfile(t *testing.T) {
	l := testLayout(t, density)
	fixtureEnv(t, l)
	for _, tc := range []struct{ active, allowed, blocked string }{
		{"1", density, baseline}, {"0", baseline, density},
	} {
		t.Setenv("IOT_LOAD_ACTIVE_DENSITY", tc.active)
		_, err := localLayout(tc.allowed, "")
		require.NoError(t, err)
		_, err = Prepare(t.Context(), tc.blocked)
		require.ErrorContains(t, err, "压测环境")
		require.NoDirExists(t, filepath.Join(l.work, "scenarios", baseline))
	}
}

func TestDensityThroughput(t *testing.T) {
	l := testLayout(t, density)
	j := &job{l: l, r: l.record()}
	var r report
	for _, g := range l.Groups {
		n := int64(g.Count) * 180
		r.Groups = append(r.Groups, groupResult{
			Phase: "steady", Group: g.Name, Sent: n * 99 / 100, Acked: n * 99 / 100,
			Expected: n * 97 / 100, OK: n * 97 / 100,
		})
	}
	var windows []map[string]int64
	for i := range 30 {
		at := 12345 + int64(i)*60000
		r.Minutes = append(r.Minutes, loadMinute{Phase: "steady", At: at, Actual: 600000, Commands: 6000})
		windows = append(windows, map[string]int64{"start_ms": at, "succeeded": 6000, "replied": 6000})
	}
	check := func() error {
		t.Helper()
		require.NoError(t, writeJSON(filepath.Join(l.runDir, "verify-downlink.json"),
			map[string]any{"command_minutes": windows}))
		return j.densityThroughput(r)
	}
	require.ErrorIs(t, j.densityThroughput(r), os.ErrNotExist)
	require.NoError(t, check())
	require.EqualValues(t, 18000000, j.r.Metrics["steady.committed_uplinks"])
	require.EqualValues(t, 17460000, j.r.Metrics["steady.successful_system_replies"])
	require.EqualValues(t, 180000, j.r.Metrics["steady.command_replies"])
	r.Groups[0].Acked -= 180001
	require.ErrorIs(t, check(), errInvalid)
	r.Groups[0].Acked += 180001
	r.Groups[0].OK -= 180000
	require.ErrorIs(t, check(), errInvalid)
	r.Groups[0].OK += 180000
	for key, value := range windows[0] {
		windows[0][key] = 0
		require.ErrorIs(t, check(), errInvalid, key)
		windows[0][key] = value
	}
	windows = windows[:29]
	require.ErrorIs(t, check(), errInvalid)
}

func TestConnectorDensityMetrics(t *testing.T) {
	t.Setenv("IOT_LOAD_CONNECTOR1_ADMIN_PORT", "29123")
	steady := timeline{Phases: []period{{"steady", 10000, 1810000, true}}}
	for _, tc := range []struct {
		name, metric, value string
		want                error
	}{
		{"pass", "", "", nil},
		{"short", "count_over_time", "118", errInvalid},
		{"disconnect", "min_over_time", "99999", errFailed},
		{"excess", "max_over_time(iot_connector", "100001", errFailed},
		{"memory", "process_resident", "3221225473", errFailed},
		{"commit", "histogram_quantile", "0.1", errFailed},
		{"missing", "histogram_quantile", "NaN", errInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := promMonitor(t, func(expr, _ string) string {
				assert.Contains(t, expr, `instance="127.0.0.1:29123"`)
				assert.Contains(t, expr, "[1800000ms]")
				switch {
				case tc.metric != "" && strings.Contains(expr, tc.metric):
					return tc.value
				case strings.Contains(expr, "count_over_time"):
					return "120"
				case strings.Contains(expr, "process_resident"):
					return "3221225472"
				case strings.Contains(expr, "uplink_commit_duration_seconds_bucket"):
					return "0.099"
				default:
					assert.Contains(t, expr, "iot_connector_connections")
					return "100000"
				}
			})
			j := monitorJob(t, density, m)
			require.ErrorIs(t, j.densityMetrics(t.Context(), steady), tc.want)
			require.ErrorIs(t, j.densityMetrics(t.Context(), timeline{}), errInvalid)
			if tc.want == nil {
				require.Len(t, j.r.Metrics, 5)
			}
		})
	}
}
