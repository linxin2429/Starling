package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	device "github.com/linxin2429/Starling/sdk/device-go"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

func testFixture(t *testing.T, n int) pipeline.Fixture {
	t.Helper()
	dir := t.TempDir()
	f := pipeline.Fixture{
		CredentialsPath: filepath.Join(dir, "devices.jsonl"),
		ConfigPath:      filepath.Join(dir, "simulator.yaml"),
		ScenarioPath:    "p2-command.yaml",
		Tenants:         map[string]string{},
	}
	var cfg strings.Builder
	var credentials bytes.Buffer
	var s struct {
		Name    string
		Tenants []string
		Groups  []struct{ Count int }
	}
	require.NoError(t, readYAML(f.ScenarioPath, &s))
	require.Equal(t, scenario, s.Name)
	require.Len(t, s.Tenants, clients)
	require.Len(t, s.Groups, 1)
	require.Equal(t, clients*perClient, s.Groups[0].Count)
	cfg.WriteString("northbound:\n  accounts:\n")
	for _, alias := range s.Tenants {
		p := pipeline.Product{Tenant: alias, TenantID: idgen.NewString(), ID: idgen.NewString(), ProductKey: idgen.Compact(idgen.New()), Alias: "json4"}
		path := filepath.Join(dir, alias+".secret")
		require.NoError(t, os.WriteFile(path, []byte(idgen.Compact(idgen.New())), 0o600))
		fmt.Fprintf(&cfg, "    %s:\n      access_key: %q\n", alias, idgen.NewString())
		f.Env = append(f.Env, "IOT_SIMULATOR_NORTHBOUND__ACCOUNTS__"+strings.ToUpper(alias)+"__SECRET_KEY_FILE="+path)
		f.Tenants[alias] = p.TenantID
		f.Products = append(f.Products, p)
		for range n {
			rec := credential{
				ProductID: p.ID, DeviceID: idgen.NewString(), DeviceName: idgen.Compact(idgen.New()),
				Auth: "secret", Secret: idgen.Compact(idgen.New()),
			}
			require.NoError(t, json.MarshalWrite(&credentials, rec))
			credentials.WriteByte('\n')
		}
	}
	require.NoError(t, os.WriteFile(f.ConfigPath, []byte(cfg.String()), 0o600))
	require.NoError(t, os.WriteFile(f.CredentialsPath, credentials.Bytes(), 0o600))
	return f
}

func TestPrepareSDK(t *testing.T) {
	f := testFixture(t, perClient)
	d, err := prepare(f, clock.Real())
	require.NoError(t, err)
	require.Len(t, d.clients, clients*perClient)
	require.Len(t, d.assignments, clients)
	assigned := map[string]bool{}
	for i, a := range d.assignments {
		require.Equal(t, i, a.Index)
		require.Len(t, a.Devices, perClient)
		require.NotEmpty(t, a.Secret)
		require.NotEmpty(t, a.AccessKey)
		for _, id := range a.Devices {
			require.False(t, assigned[id])
			assigned[id] = true
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, d.online(ctx, func(context.Context) error {
		t.Error("已取消的运行不能触发下发")
		return nil
	}), context.Canceled)
	_, err = d.newClient(device.Config{Endpoints: []string{"tcp://localhost:1883"}})
	require.Error(t, err)
}

func TestPrepareRejectsInvalidFixture(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *pipeline.Fixture){
		"缺少设备":  func(*testing.T, *pipeline.Fixture) {},
		"缺少产品":  func(_ *testing.T, f *pipeline.Fixture) { f.Products = nil },
		"其他租户":  func(_ *testing.T, f *pipeline.Fixture) { f.Products[0].TenantID = idgen.NewString() },
		"凭据缺失":  func(_ *testing.T, f *pipeline.Fixture) { f.Env = nil },
		"非私有文件": func(t *testing.T, f *pipeline.Fixture) { require.NoError(t, os.Chmod(f.CredentialsPath, 0o640)) },
		"跨场景文件": func(t *testing.T, f *pipeline.Fixture) {
			f.CredentialsPath = filepath.Join(t.TempDir(), "devices.jsonl")
		},
		"非普通文件": func(t *testing.T, f *pipeline.Fixture) {
			link := f.CredentialsPath + ".link"
			require.NoError(t, os.Symlink(f.CredentialsPath, link))
			f.CredentialsPath = link
		},
		"格式错误": func(t *testing.T, f *pipeline.Fixture) {
			require.NoError(t, os.WriteFile(f.CredentialsPath, []byte("{"), 0o600))
		},
		"重复设备": func(t *testing.T, f *pipeline.Fixture) {
			data, err := os.ReadFile(f.CredentialsPath)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(f.CredentialsPath, bytes.Repeat(data, 2), 0o600))
		},
		"配置缺失": func(_ *testing.T, f *pipeline.Fixture) { f.ConfigPath += ".missing" },
		"格式无效": func(t *testing.T, f *pipeline.Fixture) {
			require.NoError(t, os.WriteFile(f.ConfigPath, []byte("["), 0o600))
		},
		"应用缺失": func(t *testing.T, f *pipeline.Fixture) {
			require.NoError(t, os.WriteFile(f.ConfigPath, []byte("{}"), 0o600))
		},
		"场景缺失": func(_ *testing.T, f *pipeline.Fixture) { f.ScenarioPath += ".missing" },
	} {
		t.Run(name, func(t *testing.T) {
			f := testFixture(t, 1)
			change(t, &f)
			_, err := prepare(f, clock.Real())
			require.Error(t, err)
		})
	}
	rec := credential{Secret: idgen.Compact(idgen.New())}
	require.Equal(t, "[REDACTED] [REDACTED]", fmt.Sprintf("%v %#v", rec, rec))
}

func TestDeviceInvocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := devices{clock: clock.Real()}
		start := d.clock.Now()
		req := device.ServiceCall{ID: "first", Service: "count"}
		reply, err := d.invoke(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, map[string]int{"n": 1}, reply)
		require.Equal(t, 35*time.Second, d.clock.Since(start))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = d.invoke(ctx, req)
		require.ErrorIs(t, err, context.Canceled)
		req = device.ServiceCall{ID: "second", Service: "echo", Params: []byte(`{"n":29}`)}
		reply, err = d.invoke(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, req.Params, reply)
		require.Equal(t, int64(3), d.executed.Load())
		require.Equal(t, int64(1), d.repeated.Load())
	})
}
