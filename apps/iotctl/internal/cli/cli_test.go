package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/cli"
	"github.com/linxin2429/Starling/apps/iotctl/internal/kek"
	"github.com/linxin2429/Starling/apps/iotctl/internal/seed"
	"github.com/linxin2429/Starling/apps/iotctl/internal/tdinit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// harness 以给定环境变量执行 iotctl，返回退出码、stdout 与 stderr。
type harness struct {
	t    *testing.T
	env  []string
	deps cli.Deps
}

func newHarness(t *testing.T, env ...string) *harness {
	t.Helper()
	return &harness{t: t, env: env, deps: cli.Deps{Clock: clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))}}
}

func (h *harness) run(args ...string) (int, string, string) {
	h.t.Helper()
	var out, errOut bytes.Buffer
	d := h.deps
	d.Out, d.Err = &out, &errOut
	d.Environ = func() []string { return h.env }
	code := cli.Execute(context.Background(), args, d)
	return code, out.String(), errOut.String()
}

// mustRun 执行并要求成功。
func (h *harness) mustRun(args ...string) string {
	h.t.Helper()
	code, out, errOut := h.run(args...)
	require.Equal(h.t, 0, code, "iotctl %v: %s", args, errOut)
	return out
}

// mustFail 执行并要求失败，返回 stderr。
func (h *harness) mustFail(args ...string) string {
	h.t.Helper()
	code, _, errOut := h.run(args...)
	require.Equal(h.t, 1, code, "iotctl %v 应当失败", args)
	return errOut
}

func TestVersionAndConfig(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	assert.Contains(t, h.mustRun("version"), "iotctl dev")
	var info map[string]string
	require.NoError(t, json.Unmarshal([]byte(h.mustRun("version", "--json")), &info))
	assert.Equal(t, "dev", info["version"])

	// 显式指定的配置文件不存在
	assert.Contains(t, h.mustFail("-c", "/nonexistent/iotctl.yaml", "tdengine", "status"), "配置文件")
	envCfg := newHarness(t, "IOT_IOTCTL_CONFIG=/nonexistent/iotctl.yaml")
	envCfg.mustFail("tdengine", "status")
	envCfg.mustFail("seed", "run")
	// 默认配置文件不存在时使用默认值
	newHarness(t).mustRun("seed", "list")
}

func localKMSEnv(dir string) []string {
	return []string{
		"IOT_IOTCTL_KMS__LOCAL__KEYS_FILE=" + filepath.Join(dir, kek.KeysFile),
		"IOT_IOTCTL_KMS__LOCAL__PRIMARY_FILE=" + filepath.Join(dir, kek.PrimaryFile),
	}
}

func TestKEKAndCA(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	kekDir, pkiDir := filepath.Join(base, "kek"), filepath.Join(base, "pki")
	bare := newHarness(t)
	bare.mustFail("kek", "init")
	out := bare.mustRun("kek", "init", "--dir", kekDir)
	h := newHarness(t, localKMSEnv(kekDir)...)
	assert.Contains(t, out, "主版本 1")
	keys, err := os.ReadFile(filepath.Join(kekDir, kek.KeysFile))
	require.NoError(t, err)
	assert.NotContains(t, out, strings.TrimSpace(string(keys))[2:], "不能打印密钥")
	assert.Contains(t, h.mustFail("kek", "init", "--dir", kekDir), "--force")
	h.mustRun("kek", "init", "--dir", kekDir, "--force")

	h.mustFail("ca", "init")
	out = h.mustRun("ca", "init", "--dir", pkiDir, "--org", "Acme", "--root-days", "3650", "--intermediate-days", "365")
	assert.Contains(t, out, "O=Acme")
	assert.NotContains(t, out, "PRIVATE")
	h.mustFail("ca", "init", "--dir", pkiDir)
	out = h.mustRun("ca", "verify", "--dir", pkiDir)
	assert.Contains(t, out, "与清单一致，可验证到信任库")
	assert.Contains(t, out, "终端证书探针")
	assert.Contains(t, h.mustRun("ca", "rotate", "intermediate", "--dir", pkiDir), "G2")
	out = h.mustRun("ca", "rotate", "root", "--dir", pkiDir)
	assert.Contains(t, out, "cross-root-g2-by-g1.crt")
	h.mustFail("ca", "rotate", "bogus", "--dir", pkiDir)

	var verify struct {
		Findings []struct{ Level string } `json:"findings"`
	}
	require.NoError(t, json.Unmarshal([]byte(h.mustRun("ca", "verify", "--dir", pkiDir, "--json")), &verify))
	assert.NotEmpty(t, verify.Findings)
	assert.Contains(t, h.mustRun("ca", "status", "--dir", pkiDir), "previous")
	var man struct {
		CAs []struct {
			ID, Kind, Status string
		} `json:"cas"`
	}
	require.NoError(t, json.Unmarshal([]byte(h.mustRun("ca", "status", "--dir", pkiDir, "--json")), &man))
	require.Len(t, man.CAs, 5)
	h.mustFail("ca", "retire", "--dir", pkiDir)
	h.mustFail("ca", "retire", "--dir", pkiDir, "--id", man.CAs[len(man.CAs)-1].ID)

	// KEK 轮换 → Rewrap → 移除旧版本后仍可解密
	assert.Contains(t, h.mustRun("kek", "rotate", "--dir", kekDir), "主版本 2")
	assert.Contains(t, h.mustFail("kek", "retire", "--dir", kekDir, "--version", "1", "--pki-dir", pkiDir),
		"仍有 1 个数据密钥由 KEK v1 包裹", "Rewrap 之前不能移除旧版本")
	h.mustFail("kek", "rewrap")
	assert.Contains(t, h.mustRun("kek", "rewrap", "--pki-dir", pkiDir), "已 Rewrap 1 个数据密钥")
	h.mustFail("kek", "retire", "--dir", kekDir)
	h.mustFail("kek", "retire", "--dir", kekDir, "--version", "2", "--yes")
	assert.Contains(t, h.mustFail("kek", "retire", "--dir", kekDir, "--version", "1"), "--yes")
	h.mustFail("kek", "retire", "--dir", kekDir, "--version", "1", "--pki-dir", t.TempDir())
	assert.Contains(t, h.mustRun("kek", "retire", "--dir", kekDir, "--version", "1", "--pki-dir", pkiDir), "版本 1")
	h.mustRun("ca", "verify", "--dir", pkiDir)

	// 退役顺序：旧根仍签发着未退役的中间 CA 时拒绝；先退役中间 CA 再退役旧根，verify 仍通过
	var oldRoot string
	for _, ca := range man.CAs {
		if ca.Kind == "root" && ca.Status == "previous" {
			oldRoot = ca.ID
		}
	}
	assert.Contains(t, h.mustFail("ca", "retire", "--dir", pkiDir, "--id", oldRoot), "请先退役")
	for _, ca := range man.CAs {
		if ca.Kind == "intermediate" && ca.Status == "previous" {
			assert.Contains(t, h.mustRun("ca", "retire", "--dir", pkiDir, "--id", ca.ID), "已退役")
		}
	}
	h.mustRun("ca", "retire", "--dir", pkiDir, "--id", oldRoot)
	assert.Contains(t, h.mustRun("ca", "status", "--dir", pkiDir), "root         G1   retired")
	h.mustRun("ca", "verify", "--dir", pkiDir)

	// 另一把 KEK：无法解密
	other := t.TempDir()
	newHarness(t).mustRun("kek", "init", "--dir", other)
	h2 := newHarness(t, localKMSEnv(other)...)
	h2.mustFail("ca", "rotate", "intermediate", "--dir", pkiDir)
	// KMS 未配置
	newHarness(t).mustFail("ca", "verify", "--dir", pkiDir)
	h.mustFail("ca", "status", "--dir", t.TempDir())
}

type fakeTransit struct{ version uint32 }

func (f *fakeTransit) EnsureKey(context.Context) error { return nil }
func (f *fakeTransit) Rotate(context.Context) error    { f.version++; return nil }
func (f *fakeTransit) CurrentVersion(context.Context) (uint32, error) {
	return f.version, nil
}

func TestKEKProviders(t *testing.T) {
	t.Parallel()
	transitEnv := []string{
		"IOT_IOTCTL_KMS__PROVIDER=transit", "IOT_IOTCTL_KMS__TRANSIT__ADDRESS=http://openbao:8200",
		"IOT_IOTCTL_KMS__TRANSIT__TOKEN=t0ken-for-tests-only",
	}
	h := newHarness(t, transitEnv...)
	ft := &fakeTransit{version: 1}
	h.deps.NewTransit = func(crypto.TransitConfig) (kek.TransitAdmin, error) { return ft, nil }
	assert.Contains(t, h.mustRun("kek", "init"), "当前版本 1")
	assert.Contains(t, h.mustRun("kek", "rotate"), "当前版本 2")
	h.mustFail("kek", "retire", "--version", "1")

	failing := newHarness(t, transitEnv...)
	failing.deps.NewTransit = func(crypto.TransitConfig) (kek.TransitAdmin, error) { return nil, errors.New("boom") }
	failing.mustFail("kek", "init")
	failing.mustFail("kek", "rotate")

	newHarness(t, "IOT_IOTCTL_KMS__PROVIDER=transit").mustFail("kek", "init")
	newHarness(t, "IOT_IOTCTL_KMS__PROVIDER=hsm").mustFail("kek", "init")
	prod := newHarness(t, "IOT_IOTCTL_ENV=prod")
	assert.Contains(t, prod.mustFail("kek", "init", "--dir", t.TempDir()), "生产环境禁止使用本地 KEK")
	newHarness(t).mustFail("kek", "rotate", "--dir", t.TempDir())
	newHarness(t).mustFail("kek", "rotate")
}

func TestJWT(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "jwt")
	h := newHarness(t)
	h.mustFail("jwt", "init")
	out := h.mustRun("jwt", "init", "--dir", dir)
	assert.Contains(t, out, "kid=")
	h.mustFail("jwt", "init", "--dir", dir)
	h.mustRun("jwt", "init", "--dir", dir, "--force")
	keyFiles, err := filepath.Glob(filepath.Join(dir, "jwt-*.key"))
	require.NoError(t, err)
	assert.Len(t, keyFiles, 1, "--force 删除旧密钥集的私钥文件")
	assert.Contains(t, h.mustRun("jwt", "rotate", "--dir", dir), "待启用")
	assert.Contains(t, h.mustRun("jwt", "activate", "--dir", dir), "已切换")
	h.mustFail("jwt", "activate", "--dir", dir)
	status := h.mustRun("jwt", "status", "--dir", dir)
	assert.Contains(t, status, "verify")
	var man struct {
		Keys []struct{ ID, Status string } `json:"keys"`
	}
	require.NoError(t, json.Unmarshal([]byte(h.mustRun("jwt", "status", "--dir", dir, "--json")), &man))
	h.mustFail("jwt", "retire", "--dir", dir)
	for _, k := range man.Keys {
		if k.Status == "verify" {
			assert.Contains(t, h.mustRun("jwt", "retire", "--dir", dir, "--kid", k.ID), "已退役")
		}
	}
	assert.Contains(t, h.mustRun("jwt", "rotate", "--dir", dir, "--activate"), "已生成并启用")
	h.mustFail("jwt", "retire", "--dir", dir, "--kid", "missing")
	h.mustFail("jwt", "rotate", "--dir", t.TempDir())
	h.mustFail("jwt", "status", "--dir", t.TempDir())
	blocker := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	h.mustFail("jwt", "init", "--dir", filepath.Join(blocker, "jwt"))
}

type fakeAdmin struct {
	tdinit.AccountAdmin
	err error
}

func (f *fakeAdmin) EnsureDatabase(_ context.Context, o tdx.DatabaseOptions) (tdx.DatabaseInfo, error) {
	return tdx.DatabaseInfo{
		Name: o.Name, Keep: "1d", Duration: "1d", Replica: o.Replica, Precision: "ms", WALLevel: 2,
	}, f.err
}

func (f *fakeAdmin) DescribeDatabase(_ context.Context, name string) (tdx.DatabaseInfo, error) {
	return tdx.DatabaseInfo{Name: name}, f.err
}

func TestTDengine(t *testing.T) {
	t.Parallel()
	tdEnv := []string{
		"IOT_IOTCTL_TDENGINE__ENDPOINTS=td:6041", "IOT_IOTCTL_TDENGINE__USER=root",
		"IOT_IOTCTL_TDENGINE__PASSWORD=taosdata",
	}
	h := newHarness(t, tdEnv...)
	var opened int
	h.deps.OpenTDengine = func(_ context.Context, cfg tdx.Config) (tdinit.Admin, func() error, error) {
		opened++
		assert.Equal(t, []string{"td:6041"}, cfg.Endpoints)
		return &fakeAdmin{}, func() error { return nil }, nil
	}
	out := h.mustRun("tdengine", "init", "--dry-run", "--profile", "prod", "--vgroups", "8", "--db", "iot_d90")
	assert.Contains(t, out, "REPLICA 3")
	assert.Contains(t, out, "VGROUPS 8")
	assert.Zero(t, opened, "--dry-run 不连接 TDengine")
	out = h.mustRun("tdengine", "init", "--replica", "1")
	assert.Contains(t, out, "profile dev")
	assert.Contains(t, out, "iot_rollup")
	assert.Contains(t, out, "差异")
	out = h.mustRun("tdengine", "status", "--db", "iot_trace")
	assert.Contains(t, out, "iot_trace")
	assert.Equal(t, 2, opened)

	h.mustFail("tdengine", "init", "--profile", "x")
	h.mustFail("tdengine", "status", "--db", "nope")
	h.mustFail("tdengine", "init", "--db", "nope")

	failing := newHarness(t, tdEnv...)
	failing.deps.OpenTDengine = func(context.Context, tdx.Config) (tdinit.Admin, func() error, error) {
		return &fakeAdmin{err: errors.New("boom")}, func() error { return nil }, nil
	}
	failing.mustFail("tdengine", "init")
	failing.mustFail("tdengine", "status")
	unreachable := newHarness(t, tdEnv...)
	unreachable.deps.OpenTDengine = func(context.Context, tdx.Config) (tdinit.Admin, func() error, error) {
		return nil, nil, errors.New("refused")
	}
	unreachable.mustFail("tdengine", "init")
	unreachable.mustFail("tdengine", "status")

	newHarness(t).mustFail("tdengine", "init")
	prod := newHarness(t, slices.Concat(tdEnv, []string{"IOT_IOTCTL_ENV=prod", "IOT_IOTCTL_KMS__PROVIDER=transit"})...)
	assert.Contains(t, prod.mustFail("tdengine", "init"), "tdengine.password")
	staging := newHarness(t, slices.Concat(tdEnv[:2], []string{"IOT_IOTCTL_ENV=staging"})...)
	assert.Contains(t, staging.mustFail("tdengine", "init"), "tdengine.password: 密钥为空")
	assert.Contains(t, staging.mustRun("tdengine", "init", "--dry-run"), "profile dev")
}

type step struct {
	name string
	err  error
}

func (s step) Name() string                         { return s.name }
func (s step) Description() string                  { return "步骤 " + s.name }
func (s step) DependsOn() []string                  { return nil }
func (s step) Run(context.Context, *seed.Env) error { return s.err }

func TestSeed(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	assert.Contains(t, h.mustRun("seed", "list"), "没有已注册的种子步骤")
	assert.Contains(t, h.mustRun("seed", "run"), "没有需要执行的种子步骤")

	h.deps.SeedSteps = []seed.Step{step{name: "tenant"}, step{name: "demo", err: errors.New("boom")}}
	assert.Contains(t, h.mustRun("seed", "list"), "步骤 tenant")
	assert.Contains(t, h.mustRun("seed", "run", "--only", "tenant"), "tenant")
	assert.Contains(t, h.mustFail("seed", "run"), "boom")
	h.mustFail("seed", "run", "--only", "nope")

	h.deps.SeedSteps = []seed.Step{step{name: "a"}, step{name: "a"}}
	h.mustFail("seed", "list")
	h.mustFail("seed", "run")
}

func TestHealth(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/down" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "iotctl.yaml")
	yaml := "health:\n  timeout: 2s\n  services:\n    - name: ok\n      url: " + srv.URL + "/readyz\n"
	require.NoError(t, os.WriteFile(cfgFile, []byte(yaml), 0o600))

	h := newHarness(t)
	out := h.mustRun("-c", cfgFile, "health")
	assert.Contains(t, out, "service:ok")
	assert.Contains(t, out, "整体：UP")
	var rep struct{ Status string }
	require.NoError(t, json.Unmarshal([]byte(h.mustRun("-c", cfgFile, "health", "--json")), &rep))
	assert.Equal(t, "UP", rep.Status)

	down := newHarness(t)
	down.deps.HTTPClient = srv.Client()
	downYAML := filepath.Join(dir, "down.yaml")
	require.NoError(t, os.WriteFile(downYAML,
		[]byte("health:\n  http:\n    - name: down\n      url: "+srv.URL+"/down\n"), 0o600))
	assert.Contains(t, down.mustFail("-c", downYAML, "health"), "健康检查未通过")
	h.mustFail("health")
	h.mustFail("-c", cfgFile, "health", "--interval", "0s")
	newHarness(t, "IOT_IOTCTL_HEALTH__TIMEOUT=0s").mustFail("health")
}

func TestMigrate(t *testing.T) {
	t.Parallel()
	bin := t.TempDir()
	script := "#!/bin/sh\necho \"$(basename \"$0\") $*\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(bin, "device"), []byte(script), 0o700))
	h := newHarness(t, "IOT_IOTCTL_MIGRATE__SERVICES=device")

	out := h.mustRun("migrate", "--bin-dir", bin, "--config-dir", "/etc/iot", "device", "up", "--to", "5")
	assert.Equal(t, "device migrate up --to 5 -c /etc/iot/device.yaml\n", out)
	out = h.mustRun("migrate", "--bin-dir", bin, "--dry-run", "all", "status")
	assert.Contains(t, out, filepath.Join(bin, "device"))
	assert.Contains(t, h.mustRun("migrate", "--bin-dir", bin, "all", "status"), ">> migrate device")
	h.mustFail("migrate", "device")
	h.mustFail("migrate", "--bin-dir", bin, "--dry-run", "Bad", "up")
	newHarness(t).mustFail("migrate", "--dry-run", "all", "up")
}
