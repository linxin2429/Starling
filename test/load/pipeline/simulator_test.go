package pipeline

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 测量进程边界与错误码时使用最小 CLI 替身，不连接任何业务端口。
func commandFixture(t *testing.T, l *layout) simulator {
	t.Helper()
	bin := filepath.Join(l.root, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(l.runDir, "shard-0"), 0o700))
	script := `#!/bin/sh
set -eu
test "$GOMAXPROCS" = 4
test "$1" = "--config"
test "$2" = "$CFG"
test -z "${IOT_NATS_IOTCTL_PASSWORD:-}"
shift 2
echo "$*" >> "$RUN/commands"
case "$1" in
provision) test "$2" = --scenario; test "$4" = --tag;;
validate) test "$2" = --scenario;;
run) test "$2" = --scenario; test "$4" = --run-id; test "$5" = "$ID";;
verify)
  test "$3" = --run; test "$4" = "$RUN"
  case "$2" in
    presence) test "$5" = --at;;
    offline) test "$7" = --fault;test "$9" = --degraded;echo '{}' > "$RUN/verify-offline.json";;
  esac;;
report) test "$2" = --run; test "$3" = "$RUN";;
fail) exit "$2";;
*) exit 2;;
esac
`
	path := filepath.Join(bin, "simulator")
	require.NoError(t, os.WriteFile(path, []byte(script), 0o700))
	t.Setenv("IOT_NATS_IOTCTL_PASSWORD", "must-be-excluded")
	return simulator{l: l, log: io.Discard, env: []string{"ID=" + l.runID, "CFG=" + l.configPath(), "RUN=" + l.runDir}}
}

func timedFixture(t *testing.T, l *layout, at time.Time) simulator {
	t.Helper()
	s := commandFixture(t, l)
	p := period{"steady", at.UnixMilli(), at.Add(time.Minute).UnixMilli(), true}
	tl := timeline{ID: l.runID, Scenario: l.Name, Phases: []period{p}}
	require.NoError(t, writeJSON(filepath.Join(l.runDir, "shard-0", "run.json"), tl))
	require.NoError(t, writeJSON(filepath.Join(l.runDir, "report.json"), report{
		ID: l.runID, Scenario: l.Name, Devices: l.devices(), Valid: true,
	}))
	require.NoError(t, writeJSON(filepath.Join(l.runDir, "verify-presence.json"), map[string]int{"connected": 6, "online": 6}))
	return s
}

func TestCommandBoundary(t *testing.T) {
	l := testLayout(t, smoke)
	s := commandFixture(t, l)
	ctx := t.Context()
	cat := catalog{Complete: true, Products: []Product{{Tenant: "demo", Alias: "q", ID: idgen.NewString()}}}
	require.NoError(t, writeJSON(l.credentialsPath()+".meta.json", cat))
	c, err := s.provision(ctx)
	require.NoError(t, err)
	require.Equal(t, cat, c)
	p, err := c.find("demo", "q")
	require.NoError(t, err)
	require.Equal(t, p, c.Products[0])
	_, err = c.find("demo", "missing")
	require.Error(t, err)
	require.NoError(t, s.start(ctx, 1234))
	for _, tc := range []struct {
		code string
		want error
	}{{"3", errFailed}, {"4", errInvalid}, {"1", nil}, {"2", nil}} {
		err := s.invoke(ctx, "fail", tc.code)
		require.Error(t, err)
		if tc.want != nil {
			require.ErrorIs(t, err, tc.want)
		} else {
			require.NotErrorIs(t, err, errInvalid)
		}
	}
}

// 注入使设备断开时，只接受列出的检查项不满足，其余情形保留运行无效的结论。
func TestAcceptDisruptedChecks(t *testing.T) {
	unusable := invalid("运行无效")
	broken := errors.New("进程退出")
	for _, tc := range []struct {
		name   string
		allow  []string
		err    error
		checks map[string]bool
		want   error
	}{
		{"运行有效", []string{"load"}, nil, nil, nil},
		{"没有列出检查项", nil, unusable, map[string]bool{"load": false}, errInvalid},
		{"只有列出的检查项不满足", []string{"disconnects", "downlink"}, unusable, map[string]bool{"clock": true, "disconnects": false}, nil},
		{"另有检查项不满足", []string{"disconnects"}, unusable, map[string]bool{"clock": false, "disconnects": false}, errInvalid},
		{"报告没有不满足的检查项", []string{"disconnects"}, unusable, map[string]bool{"clock": true}, errInvalid},
		{"缺少报告", []string{"disconnects"}, unusable, nil, os.ErrNotExist},
		{"其他错误", []string{"disconnects"}, broken, map[string]bool{"disconnects": false}, broken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.checks != nil {
				require.NoError(t, writeJSON(filepath.Join(dir, "report.json"), map[string]any{"checks": tc.checks}))
			}
			require.ErrorIs(t, simulator{allow: tc.allow}.accept(tc.err, dir), tc.want)
		})
	}
}

func TestFullSmokeSequence(t *testing.T) {
	l := testLayout(t, smoke)
	m, err := localMonitor(clock.Real())
	require.NoError(t, err)
	dir := filepath.Join(l.root, "deploy", "observability", "prometheus", "file_sd")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	want := m.clk.Now().Add(time.Minute)
	sim := timedFixture(t, l, want)
	j := &job{l: l, monitor: m, clk: m.clk, r: l.record(), prepared: prepared{sim: sim}}
	defer j.close()
	var called bool
	e := &experiment{job: j, observe: func(_ context.Context, start, end time.Time) error {
		assert.Equal(t, want.UnixMilli(), start.UnixMilli())
		assert.Equal(t, time.Minute, end.Sub(start))
		called = true
		return nil
	}}
	require.NoError(t, j.live(t.Context(), e.inspect))
	require.True(t, called)
	require.NoError(t, e.check(t.Context()))
	_, err = os.Stat(filepath.Join(dir, "load-test.local.yaml"))
	require.ErrorIs(t, err, os.ErrNotExist)
	b, err := os.ReadFile(filepath.Clean(filepath.Join(l.runDir, "commands")))
	require.NoError(t, err)
	for _, name := range []string{"run --scenario", "verify presence", "report --run", "verify uplink", "verify downlink"} {
		require.Contains(t, string(b), name)
	}
	require.Error(t, e.wait(t.Context(), "missing"))
}

func TestVerifyCommands(t *testing.T) {
	const delta = "scheduler=0,quota=0,product_config=0,session_read=0"
	for _, name := range []string{outage, debounce, killConnector, redelivery, scriptLoop, columnSets} {
		t.Run(name, func(t *testing.T) {
			l := testLayout(t, name)
			s := commandFixture(t, l)
			require.NoError(t, s.verify(t.Context(), delta))
			if name == scriptLoop {
				require.Empty(t, verifyKinds(name))
				return
			}
			contents, err := os.ReadFile(filepath.Clean(filepath.Join(l.runDir, "commands")))
			require.NoError(t, err)
			if name == outage || name == columnSets {
				require.Contains(t, string(contents), "--wait 15m")
			} else {
				require.Contains(t, string(contents), "--wait 5m")
			}
		})
	}
}

func TestRejectMixedRuns(t *testing.T) {
	l := testLayout(t, smoke)
	s := commandFixture(t, l)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := s.schedule(ctx, clock.Real())
	require.ErrorIs(t, err, context.Canceled)
	path := filepath.Join(l.runDir, "shard-0", "run.json")
	require.NoError(t, writeJSON(path, timeline{ID: "other", Scenario: l.Name}))
	_, err = s.schedule(t.Context(), clock.Real())
	require.Error(t, err)
	require.NoError(t, privateWrite(path, []byte("invalid")))
	_, err = s.schedule(t.Context(), clock.Real())
	require.Error(t, err)
	data := filepath.Join(l.runDir, "verify-presence.json")
	require.NoError(t, writeJSON(data, map[string]int{"connected": 1}))
	_, err = s.presence(t.Context(), time.Unix(1234, 0))
	require.ErrorIs(t, err, errInvalid)
	require.NoError(t, writeJSON(data, map[string]int{"connected": 1, "online": 2}))
	_, err = s.presence(t.Context(), time.Unix(1234, 0))
	require.ErrorIs(t, err, errFailed)
	problem := errors.New("test canceled")
	s2 := &Session{done: make(chan struct{}), cancel: cancel, err: problem}
	close(s2.done)
	require.ErrorIs(t, s2.ValidateBaseline(t.Context()), problem)
	pending := &Session{done: make(chan struct{})}
	require.ErrorIs(t, pending.ValidateBaseline(ctx), context.Canceled)
	require.ErrorIs(t, s2.Wait(), problem)
	require.ErrorIs(t, s2.Close(), problem)
}
