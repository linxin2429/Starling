package pipeline

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func testLayout(t *testing.T, name string) *layout {
	t.Helper()
	root := t.TempDir()
	project := "starling-load-test"
	l, err := newLayout(root, project, "127.0.0.1", name, "")
	require.NoError(t, err)
	source := name
	switch name {
	case smallBaseline, singleBaseline, columnSets, density:
		source = baseline
	case "":
		source = smoke
	}
	dir := filepath.Join("configs", "simulator")
	if source == "p2-command" {
		dir = filepath.Join("test", "load", "command")
	}
	content, err := os.ReadFile(filepath.Clean(filepath.Join("..", "..", "..", dir, source+".yaml")))
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o700))
	require.NoError(t, privateWrite(filepath.Join(root, dir, source+".yaml"), content))
	require.NoError(t, l.prepareScenario())
	require.NoError(t, privateWrite(filepath.Join(l.work, "project"), []byte(project)))
	return l
}

func fixtureEnv(t *testing.T, l *layout) {
	t.Helper()
	t.Setenv("IOT_LOAD_ROOT", l.root)
	t.Setenv("IOT_LOAD_GATEWAY", l.gateway)
	t.Setenv("IOT_LOAD_PROJECT", l.project)
	t.Setenv("IOT_DAILY_PROJECT", "starling-daily")
	t.Setenv("IOT_TEST_SUITE", "load")
	t.Setenv("IOT_TDENGINE_READER_PASSWORD", rand.Text())
}

func TestScenarios(t *testing.T) {
	for _, name := range []string{
		smoke, baseline, smallBaseline, singleBaseline, columnSets, reconnect, killConnector, debounce,
		redelivery, outage, scriptLoop, scriptAlloc, scriptDown, scriptSlow, scriptMedium, scriptTenant, "p2-command",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("IOT_LOAD_CONNECTOR1_MQTT_PORT", "24465")
			t.Setenv("IOT_CONNECTOR1_MQTT_PORT", "24452")
			l := testLayout(t, name)
			fixtureEnv(t, l)
			require.Positive(t, l.devices())
			require.Equal(t, name, l.Name)
			require.LessOrEqual(t, len(l.runID), 64)
			if name == smoke {
				assert.Equal(t, "tcp://127.0.0.1:24452", l.Targets[0])
			} else {
				assert.Equal(t, "tcp://127.0.0.1:24465", l.Targets[0])
			}
			require.Equal(t, name == scriptSlow || name == scriptAlloc || name == scriptTenant || name == scriptMedium, l.needsCalibration())
			caseLayout, err := localLayout(name, "")
			require.NoError(t, err)
			require.Equal(t, l.credentialsPath(), caseLayout.credentialsPath())
			groups, err := l.targets()
			require.NoError(t, err)
			require.Equal(t, "simulator", groups[0].Labels["service"])
			if name != smoke {
				require.Len(t, groups[1].Targets, 4)
			}
			if name == smallBaseline {
				require.Equal(t, 10000, l.devices())
			}
			if name == singleBaseline {
				require.Equal(t, []string{"load_a"}, l.Tenants)
			}
			if name == columnSets {
				require.Equal(t, 100000, l.devices())
				products := 0
				for _, g := range l.Groups {
					products += min(g.Count, len(l.Tenants))
				}
				require.Equal(t, 200, products)
			}
		})
	}
}

func TestRejectUnsafeLayouts(t *testing.T) {
	for _, tc := range []struct{ name, fault string }{{"../bad", ""}, {smoke, "processor"}, {debounce, "any"}} {
		_, err := newLayout(t.TempDir(), "starling-load", "127.0.0.1", tc.name, tc.fault)
		require.Error(t, err)
	}
	_, err := newLayout("relative", "starling-load", "0.0.0.0", smoke, "")
	require.Error(t, err)
	for _, host := range []string{"::", "::1", "0.0.0.0", "example.invalid", "192.0.2.10", "255.255.255.255"} {
		_, err := newLayout(t.TempDir(), "starling-load", host, smoke, "")
		require.Error(t, err)
	}
	for _, s := range []scenario{
		{Name: smoke, Tenants: []string{"other"}},
		{Name: smoke, Tenants: []string{"demo"}, ScriptPools: routing{Same: [][]string{{"a", "b"}}}},
		{Tenants: []string{"../bad"}},
		{Tenants: []string{"x", "x"}},
		{},
	} {
		require.Error(t, s.validateTenants())
	}
	l := testLayout(t, "")
	require.Error(t, l.rewriteTargets(nil))
	for _, value := range []any{"http://example.com", "tcp://127.0.0.1:8080", 1} {
		require.Error(t, l.rewriteTargets(map[string]any{"targets": []any{value}}))
	}
	for _, v := range []string{"0", "65536", "-1", "http://example.com"} {
		t.Setenv("IOT_CONNECTOR1_MQTT_PORT", v)
		require.Error(t, l.prepareScenario())
	}
	fixtureEnv(t, l)
	t.Setenv("IOT_LOAD_PROJECT", "starling-load-other")
	_, err = localLayout(smoke, "")
	require.Error(t, err)
	t.Setenv("IOT_LOAD_PROJECT", "starling")
	_, err = localLayout(smoke, "")
	require.Error(t, err)
	require.Error(t, RunObserved(t.Context(), smoke, 0, nil))
	_, err = StartSession(t.Context(), scriptAlloc, 0)
	require.Error(t, err)
}

func TestPrivateFiles(t *testing.T) {
	l := testLayout(t, smoke)
	fixtureEnv(t, l)
	dir := filepath.Join(l.root, "deploy", "observability", "prometheus", "file_sd")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	path, err := l.discovery()
	require.NoError(t, err)
	_, err = l.discovery()
	require.ErrorIs(t, err, os.ErrExist)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
	require.NoError(t, os.Remove(path))
	t.Setenv("IOT_TDENGINE_READER_PORT", "24436")
	users := accounts{"demo": {ID: idgen.NewString(), Code: "demo", AccessKey: rand.Text(), DB: "test"}}
	env, err := l.writeConfig("http://127.0.0.1:24428", users)
	require.NoError(t, err)
	require.Len(t, env, 2)
	config, err := os.ReadFile(filepath.Clean(l.configPath()))
	require.NoError(t, err)
	require.NotContains(t, string(config), os.Getenv("IOT_TDENGINE_READER_PASSWORD"))
	require.Contains(t, string(config), "127.0.0.1:24436")
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(config, &doc))
	require.EqualValues(t, int64(4093640704), doc["memory_limit_bytes"])
	p := prepared{sim: simulator{l: l, env: env}, users: users}
	require.Equal(t, "demo", p.public().TenantCodes["demo"])
	require.Equal(t, users["demo"].ID, p.public().Tenants["demo"])
	info, err = os.Stat(l.secret("td-reader"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	require.Error(t, privateWrite(l.runDir, []byte("denied")))
	t.Setenv("IOT_TDENGINE_READER_PASSWORD", "")
	_, err = l.writeConfig("", users)
	require.Error(t, err)
}

func TestScheduleAndRoutes(t *testing.T) {
	l := testLayout(t, scriptAlloc)
	pools := map[string]string{"a": "p0"}
	require.True(t, l.ScriptPools.matchesPool("b", "p0", pools))
	require.False(t, l.ScriptPools.matchesPool("b", "p1", pools))
	require.True(t, l.ScriptPools.matchesPool("c", "p1", pools))
	require.False(t, l.ScriptPools.matchesPool("c", "p0", pools))
	tt := timeline{Phases: []period{{"steady", 1, 120001, true}}}
	at, err := tt.at("steady+1m")
	require.NoError(t, err)
	require.Equal(t, int64(60001), at.UnixMilli())
	for _, spec := range []string{"steady+-1s", "steady+2m", "steady+a", "missing"} {
		_, err := tt.at(spec)
		require.Error(t, err)
	}
	clk := clock.NewFake(at)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, waitUntil(ctx, clk, at.Add(time.Minute)), context.Canceled)
	require.NoError(t, waitUntil(t.Context(), clk, at))
	p := filepath.Join(l.runDir, "pipeline.json")
	r := l.record()
	for _, tc := range []struct {
		err    error
		status string
	}{
		{nil, "pass"},
		{invalid("a"), "invalid"},
		{failed("b"), "failed"},
		{errors.New("other"), "error"},
	} {
		if err := r.finish(p, tc.err); tc.err != nil {
			require.ErrorIs(t, err, tc.err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, tc.status, r.Status)
	}
}

func TestOperationNeedsOwner(t *testing.T) {
	l := testLayout(t, smallBaseline)
	fixtureEnv(t, l)
	ctx := t.Context()
	require.NoError(t, os.Remove(filepath.Join(l.work, "project")))
	_, err := StartSession(ctx, smallBaseline, 0)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorIs(t, RunObserved(ctx, baseline, 0, nil), os.ErrNotExist)
	_, err = Prepare(ctx, baseline)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = AdminToken(ctx, baseline, "load_a")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorIs(t, DisableTenant(ctx, baseline, "load_a", true), os.ErrNotExist)
	t.Setenv("IOT_LOAD_ACTION", "revoke")
	require.ErrorIs(t, run(ctx), os.ErrNotExist)
	t.Setenv("IOT_LOAD_GATEWAY", "0.0.0.0")
	_, err = localLayout(smallBaseline, "")
	require.ErrorContains(t, err, "网关")
}

func TestEnvironmentPreflight(t *testing.T) {
	l := testLayout(t, smallBaseline)
	fixtureEnv(t, l)
	ctx := t.Context()
	t.Setenv("IOT_NATS_PORT", "not-a-port")
	_, err := StartSession(ctx, smallBaseline, 0)
	require.ErrorContains(t, err, "IOT_NATS_PORT")
	t.Setenv("IOT_PROMETHEUS_PORT", "0")
	require.ErrorContains(t, RunObserved(ctx, smallBaseline, 0, nil), "IOT_PROMETHEUS_PORT")
	t.Setenv("SCENARIO", "p2-command")
	t.Setenv("FAULT", "")
	t.Setenv("IOT_LOAD_ACTION", "run")
	require.ErrorContains(t, run(ctx), "Prepare")
	t.Setenv("IOT_LOAD_ACTION", "revoke")
	require.ErrorIs(t, run(ctx), os.ErrNotExist)
	require.ErrorIs(t, RunObserved(ctx, outage, 0, nil), os.ErrNotExist)
	for _, d := range []time.Duration{-time.Minute, 4 * time.Minute, 90 * time.Second, 31 * time.Minute} {
		_, err = StartSession(ctx, smallBaseline, d)
		require.ErrorContains(t, err, "稳态时长", d)
	}
	require.ErrorContains(t, RunObserved(ctx, outage, 10*time.Minute, nil), "稳态时长")
	_, err = Prepare(ctx, outage)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = Prepare(ctx, smallBaseline)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestShortSteady(t *testing.T) {
	l := testLayout(t, baseline)
	fixtureEnv(t, l)
	require.NoError(t, l.setSteady(10*time.Minute))
	require.NoError(t, l.prepareScenario())
	content, err := os.ReadFile(l.scenarioPath())
	require.NoError(t, err)
	require.Regexp(t, `duration: 10m0s\n\s+measure: true\n\s+name: steady`, string(content))
	r := report{ID: l.runID, Valid: true, Scenario: baseline, Devices: l.devices()}
	for i := range 10 {
		r.Minutes = append(r.Minutes, loadMinute{Phase: "steady", At: 12345 + int64(i)*60000, Actual: 600000})
	}
	require.NoError(t, r.check(l, nil))
	r.Minutes = r.Minutes[:9]
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	require.Error(t, shortenSteady(map[string]any{}, time.Minute))
}

func TestConnectionBudget(t *testing.T) {
	l := testLayout(t, baseline)
	start := time.Unix(1234, 0)
	for _, n := range []string{"", "-1", "262143", "unavailable"} {
		require.ErrorIs(t, l.connectionBudget(start, n), errInvalid)
	}
	require.NoError(t, l.connectionBudget(start, "262144\n"))
	path := filepath.Join(l.work, "last-large-run")
	require.NoError(t, privateWrite(path, []byte("earlier-run")))
	require.NoError(t, os.Chtimes(path, start, start))
	require.ErrorIs(t, l.connectionBudget(start.Add(119*time.Second), "524288"), errInvalid)
	require.NoError(t, l.connectionBudget(start.Add(120*time.Second), "524288"))
}
