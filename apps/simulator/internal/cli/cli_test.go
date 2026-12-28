package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/credfile"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/recordfile"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type fixture struct {
	config, scenario, dir, key string
	args                       []string
	product                    provision.Product
	device                     provision.Credential
	mux                        *http.ServeMux
}

func newFixture(t *testing.T, endpoint string) *fixture {
	t.Helper()
	return fixtureForProfile(t, endpoint, "json4")
}

func fixtureForProfile(t *testing.T, endpoint, profile string) *fixture {
	t.Helper()
	f := &fixture{dir: t.TempDir(), mux: http.NewServeMux(), key: crypto.RandomBase62(36)}
	f.product = provision.Product{
		Key: scenario.Key{Tenant: "demo", Product: profile, Auth: "secret"}, TenantID: idgen.NewString(),
		ProductID: idgen.NewString(), ProductKey: "demo0001", Profile: profile, DebounceMS: 5000,
	}
	if profile == "json2" {
		f.product.LateThresholdMS = scenario.SampleThreshold.Milliseconds()
	}
	f.device = provision.Credential{ProductID: f.product.ProductID, DeviceID: idgen.NewString(), DeviceName: "sim-demo1", Auth: "secret", Secret: crypto.RandomBase62(32)}
	creds := filepath.Join(f.dir, "creds")
	store, err := credfile.Open(creds, true)
	require.NoError(t, err)
	require.NoError(t, store.Commit(provision.Metadata{Complete: true, Tag: "p2", Products: []provision.Product{f.product}}))
	require.NoError(t, store.Append([]provision.Credential{f.device}))
	require.NoError(t, store.Close())
	gateway := httptest.NewServer(f.mux)
	t.Cleanup(gateway.Close)
	cfg := fmt.Sprintf(`app: {env: test, admin: {addr: ""}}
out_dir: %q
credentials_path: %q
northbound:
  url: %q
  accounts:
    demo: {tenant_id: %q, access_key: simulator, secret_key: %q, storage_db: iot_d90}
`, f.dir, creds, gateway.URL, f.product.TenantID, f.key)
	scenarioYAML := fmt.Sprintf(`version: 1
name: smoke
seed: 17
targets: [tcp://%s]
tenants: [demo]
groups: [{name: main, profile: json4, count: 1}]
connect: {rate: 1, margin: 1s}
load: {rate: 1, mix: {property: 100}}
phases: [{name: steady, duration: 2s, measure: true}, {name: drain, duration: 1s, load_ratio: 0}]
`, endpoint)
	f.config = filepath.Join(f.dir, "config.yaml")
	if profile == "json2" {
		scenarioYAML = strings.NewReplacer("name: smoke", "name: observations", "json4", "json2",
			"load: {rate: 1", "load: {sample_interval: 1s, rate: 1").Replace(scenarioYAML)
	}
	f.scenario = filepath.Join(f.dir, "scenario.yaml")
	require.NoError(t, os.WriteFile(f.config, []byte(cfg), 0o600))
	require.NoError(t, os.WriteFile(f.scenario, []byte(scenarioYAML), 0o600))
	f.args = []string{"--config", f.config, "--scenario", f.scenario}
	return f
}

func (f *fixture) execute(t *testing.T, code int, args ...string) string {
	t.Helper()
	var out, diag bytes.Buffer
	got := Execute(t.Context(), args, &out, &diag)
	for _, s := range []string{f.key, f.device.Secret} {
		require.NotContains(t, out.String(), s)
		require.NotContains(t, diag.String(), s)
	}
	require.Equal(t, code, got, "args=%q diag=%s out=%s", args, diag.String(), out.String())
	if code == badConfig {
		require.Empty(t, out.String())
		require.NotEmpty(t, diag.String())
	}
	return out.String()
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestCommands(t *testing.T) {
	f := newFixture(t, "127.0.0.1:1883")
	require.NotEmpty(t, f.execute(t, ok, "version"))
	require.Contains(t, f.execute(t, ok, "--help"), "provision")
	require.JSONEq(t, `{"scenario":"smoke","devices":1,"tag":"p2"}`, f.execute(t, ok, append([]string{"validate"}, f.args...)...))
	for _, tag := range []string{"p2", "other", "../invalid"} {
		code := badConfig
		if tag == "p2" {
			code = ok
		}
		f.execute(t, code, append([]string{"provision", "--tag", tag}, f.args...)...)
	}
	for _, a := range [][]string{
		{"unknown"},
		{"version", "foo"},
		{"report", "--run", f.dir},
		{"run", "--scenario", f.scenario, "--config", "missing"},
		{"validate", "--scenario", "missing"},
		{"verify", "latest", "--config", "missing"},
		{"verify", "offline", "--fault", "postgres"},
		{"verify", "presence", "--at", "tomorrow"},
		{"verify", "downlink", "--wait", "-1s"},
		{"verify", "uplink", "--config", f.config, "--run", f.dir},
	} {
		f.execute(t, badConfig, a...)
	}
	for _, a := range [][]string{{"--shard", "1/1"}, {"--shard", "0/2"}, {"--start-at", "invalid"}, {"--script-loops-per-ms", "-1"}, {"--run-id", "../bad"}} {
		f.execute(t, badConfig, append(append([]string{"run"}, a...), f.args...)...)
	}
	cfg, err := scenario.Read(f.scenario)
	require.NoError(t, err)
	clk := clock.NewFake(time.Unix(0, 0))
	cmd := command{clk: clk, shard: "0/1"}
	params, err := cmd.params(cfg, "sim")
	require.NoError(t, err)
	require.NotEmpty(t, params.ID)
	require.Equal(t, clk.Now().Add(10*time.Second), params.Start)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	run := append([]string{"run", "--run-id", "existing"}, f.args...)
	require.Equal(t, failed, Execute(ctx, run, io.Discard, io.Discard))
	existing := filepath.Join(f.dir, "existing")
	require.NoDirExists(t, existing)
	require.NoError(t, os.MkdirAll(filepath.Join(existing, "shard-0"), 0o700))
	f.execute(t, failed, run...)
	require.Equal(t, failed, Execute(t.Context(), []string{"version"}, brokenWriter{}, io.Discard))
}

func TestOfflineFlags(t *testing.T) {
	valid := "scheduler=1,quota=0,product_config=2,session_read=3"
	f := verifyFlags{at: "2026-11-19T02:11:16.329Z", opts: verify.Options{Kind: "offline", Fault: "valkey"}, degraded: valid}
	require.NoError(t, f.parse())
	require.Equal(t, int64(2), f.opts.Degraded["product_config"])
	require.Equal(t, int64(329), f.opts.At.UnixMilli()%1000)
	f.opts.Fault = "scheduler"
	for _, bad := range []string{"", "scheduler=0", "scheduler=-1", valid + ",quota=1", valid + ",other=1", valid + ",scheduler=0"} {
		f.degraded = bad
		require.Error(t, f.parse())
	}
}

func (f *fixture) recorded(t *testing.T, id string, online bool) string {
	t.Helper()
	p := f.product
	d := f.device.DeviceID
	start := clock.Real().Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute).UnixMilli()
	r := &ledger.Run{
		ID: id, Scenario: "smoke", Shard: "0/1", Version: "dev", Digest: "sha", Devices: 1,
		StartMS: start, EndMS: start + 60000, Phases: []scenario.Period{{Name: "steady", StartMS: start + 1000, EndMS: start + 60000, Measure: true}},
		Products: []ledger.Product{{ProductID: p.ProductID, ProductKey: p.ProductKey, TenantID: p.TenantID, DebounceMS: p.DebounceMS, Devices: []string{d}}},
	}
	files, err := recordfile.Begin(f.dir, r, clock.Real())
	require.NoError(t, err)
	files.Connection(ledger.Connection{DeviceID: d, Event: "up", MS: start + 500})
	book := ledger.NewDevice(d, p.TenantID, p.ProductID, r.StartMS, r.EndMS, false)
	message := load.Message{Kind: load.Property, Seq: 1, Properties: 1, Timestamp: start + 1500}
	book.Enqueued(message, "TEST-1")
	book.Finish(message, ledger.Outcome{Code: 200, Committed: true, Attempts: 1})
	stats := ledger.NewStats(r, []string{"main"})
	stats.Check("online", online)
	stats.Check("clock", true)
	report := stats.Close()
	require.NoError(t, files.Finish(r, &report, stats, []*ledger.Device{book}))
	require.NoError(t, files.Close())
	return filepath.Join(f.dir, id)
}

func TestReportAndVerify(t *testing.T) {
	f := newFixture(t, "127.0.0.1:1883")
	path := f.recorded(t, "demo", true)
	bad := f.recorded(t, "invalid", false)
	require.Contains(t, f.execute(t, ok, "report", "--run", path), `"valid":true`)
	require.Contains(t, f.execute(t, invalid, "report", "--run", bad), `"valid":false`)
	f.execute(t, badConfig, "verify", "presence", "--run", path, "--config", f.config, "--at", "1970-01-01T00:00:00Z")
	f.execute(t, ok, "verify", "presence", "--run", path, "--config", f.config, "--watch")
	f.execute(t, invalid, "verify", "latest", "--run", bad, "--config", f.config, "--wait", "0s")
	f.execute(t, invalid, "verify", "uplink", "--run", bad, "--config", f.config, "--wait", "0s")
	f.execute(t, badConfig, "verify", "uplink", "--run", path, "--config", f.config, "--wait", "0s")
	latest := []string{"verify", "latest", "--run", path, "--config", f.config, "--wait", "0s"}
	f.execute(t, failed, latest...)
	var count atomic.Int32
	f.mux.HandleFunc("GET /api/v1/latestProperties:batchGet", func(w http.ResponseWriter, r *http.Request) {
		name := "devices/" + f.device.DeviceID + "/latestProperties"
		assert.Equal(t, name, r.URL.Query().Get("names"))
		_, err := fmt.Fprintf(w, `{"latestProperties":[{"name":%q,"samples":[{"propertyId":"seq","value":{"intValue":"%d"}}]}]}`, name, count.Add(1))
		assert.NoError(t, err)
	})
	require.Contains(t, f.execute(t, ok, latest...), `"compared":1`)
	require.Contains(t, f.execute(t, 3, latest...), `"mismatch":1`)
	require.FileExists(t, filepath.Join(path, "verify-latest.json"))
	require.Contains(t, f.execute(t, ok, "report", "--run", path), `"latest":3`)
}
