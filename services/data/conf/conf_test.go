package conf

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
)

const configFile = "../../../configs/data.yaml"

func secret(t *testing.T, content string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
	return file
}

func env(values ...string) pkgconf.Option {
	return pkgconf.WithEnviron(func() []string {
		result := make([]string, len(values))
		for i, value := range values {
			result[i] = EnvPrefix + value
		}
		return result
	})
}

func settings(t *testing.T, unit string) []string {
	t.Helper()
	svc, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	key, err := svc.MarshalPEM()
	require.NoError(t, err)
	vars := []string{
		"UNITS=" + unit,
		"OSS__ACCESS_KEY=data-" + unit,
		"OSS__SECRET_KEY_FILE=" + secret(t, rand.Text()+rand.Text()),
		"NATS__USER=data-" + unit,
		"CACHE__USERNAME=data-" + unit,
		"CACHE__PASSWORD_FILE=" + secret(t, rand.Text()+rand.Text()),
		"TDENGINE__ENDPOINTS=t1:6041,t2:6041",
		"TDENGINE__PASSWORD_FILE=" + secret(t, rand.Text()+rand.Text()),
		"SERVICE_TOKEN__KEYS__DATADEV1__PRIVATE_KEY_FILE=" + secret(t, string(key)),
	}
	if unit == UnitWriter {
		return append(vars, "TDENGINE__USER="+tdx.WriterAccount,
			"WRITER__INGEST__SOURCE_EPOCH="+idgen.New().String(),
			"WRITER__INGEST__BASELINE_PATH="+t.TempDir()+"/baseline.json",
			"WRITER__INGEST__PLAN_MAINTAINER_NATS__PASSWORD_FILE="+secret(t, rand.Text()+rand.Text()),
			"LATEST__PROOF_EPOCH="+idgen.New().String())
	}
	gateway, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(gateway.Public().Key)
	require.NoError(t, err)
	rule, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pubRule, err := authn.MarshalPublicKeyPEM(rule.Public().Key)
	require.NoError(t, err)
	return append(vars, "TDENGINE__USER="+tdx.ReaderAccount,
		"PRINCIPAL_TOKEN__KEYS__RULEDEV1__PUBLIC_KEY_FILE="+secret(t, string(pubRule)),
		"PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY_FILE="+secret(t, string(pub)),
		"PAGINATION__KEY_FILE="+secret(t, rand.Text()+rand.Text()))
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	_, err := LoadConfig(configFile, env())
	require.ErrorContains(t, err, "units")
	for _, tc := range []struct {
		unit string
		pool int
	}{{UnitWriter, 24}, {UnitAPI, 32}} {
		t.Run(tc.unit, func(t *testing.T) {
			t.Parallel()
			vars := settings(t, tc.unit)
			cfg, err := LoadConfig(configFile, env(vars...))
			require.NoError(t, err)
			assert.False(t, cfg.IsProd())
			assert.True(t, cfg.Has(tc.unit))
			assert.Equal(t, tc.pool, cfg.TDengine.MaxOpenConns)
			assert.Equal(t, 16, cfg.TDengine.MaxIdleConns)
			assert.Equal(t, 16, cfg.ReaderConfig().MaxIdleConns)
			small := cfg
			small.TDengine.MaxOpenConns = 8
			assert.Equal(t, 8, small.TDConfig().MaxIdleConns)
			assert.Equal(t, []string{"t1:6041", "t2:6041"}, cfg.TDengine.Endpoints)
			assert.Equal(t, 16, cfg.TDengine.WriteConnsPerDB)
			assert.Equal(t, 12*time.Second, cfg.TDengine.ReadTimeout)
			assert.Equal(t, 100, cfg.DLQ.ReplayStepSize)
			assert.Equal(t, int32(10), cfg.DB.MaxConns)
			assert.Equal(t, int32(2), cfg.DBPlatform.MaxConns)
			assert.Equal(t, 30*time.Second, cfg.Route.RefreshInterval)
			assert.Equal(t, 3, cfg.TDengine.Breaker.Failures)
			assert.Equal(t, 5, cfg.Writer.ProductBreaker.Failures)
			assert.Equal(t, 10, cfg.Latest.Breaker.Failures)
			assert.Equal(t, 8, cfg.Query.ConcurrencyPerTenant)
			assert.Equal(t, 4, cfg.Query.RequestParallelism)
			assert.False(t, cfg.Telemetry.Enabled)
			vars = append(vars, "TELEMETRY__ENABLED=true")
			cfg, err = LoadConfig(configFile, env(vars...))
			require.NoError(t, err)
			assert.True(t, cfg.Telemetry.Enabled)
			vars = append(vars, "APP__ENV=prod")
			_, err = LoadConfig(configFile, env(vars...))
			require.NoError(t, err)
			vars = append(vars, "CACHE__PASSWORD_FILE="+secret(t, "dev-valkey-data-writer"))
			_, err = LoadConfig(configFile, env(vars...))
			require.Error(t, err)
		})
	}
}

func TestInvalidSettings(t *testing.T) {
	t.Parallel()
	api, err := LoadConfig(configFile, env(settings(t, UnitAPI)...))
	require.NoError(t, err)
	api.Purge.DB.Password = rand.Text()
	require.ErrorContains(t, api.Validate(), "data-api 禁止加载清理口令")
	api.Purge.DB.Password = ""
	api.Units = []string{UnitWriter, UnitAPI}
	api.TDReader = api.TDengine.Config
	api.TDengine.User = tdx.WriterAccount
	api.TDengine.Endpoints = []string{"writer1:6041", "writer2:6041"}
	require.NoError(t, api.Validate())
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"reader", func(c *Config) { c.TDReader.Password = "" }, "tdengine_reader"},
		{"noReader", func(c *Config) { c.TDReader.Endpoints = nil }, "tdengine_reader"},
		{"duplicate", func(c *Config) { c.Units = []string{UnitWriter, UnitWriter} }, "units"},
		{"combinedProd", func(c *Config) { c.App.Env = app.EnvProd }, "units"},
		{"deduplicate", func(c *Config) {
			c.App.Env = app.EnvProd
			c.Units = []string{UnitAPI}
			c.TDengine.Endpoints = []string{"t:1", "t:1"}
		}, "endpoints"},
		{"dbPlatform", func(c *Config) { c.DB.AllowPlatform = true }, "db 不得"},
		{"platform", func(c *Config) { c.DBPlatform.AllowPlatform = false }, "db_platform"},
		{"credentials", func(c *Config) { c.App.Env = app.EnvProd; c.Units = []string{UnitWriter} }, "nats.user"},
		{"role", func(c *Config) { c.TDengine.User = tdx.ReaderAccount }, "tdengine.user"},
		{"route", func(c *Config) { c.Route.ActivationDelay = 89 * time.Second }, "route.activation_delay"},
		{"refresh", func(c *Config) { c.Route.ReconcileInterval = 0 }, "reconcile_interval"},
		{"probe", func(c *Config) { c.Writer.ProductBreaker.ProbeInterval = time.Minute }, "product_breaker"},
		{"queue", func(c *Config) { c.Latest.BackfillQueue = 0 }, "latest"},
		{"telemetryEpoch", func(c *Config) { c.Telemetry.Enabled = true }, "source_epoch"},
		{"telemetryPartitions", func(c *Config) { c.Telemetry.Enabled = true; c.NATS.Partitions = 513 }, "512"},
		{"zero", func(c *Config) { c.Writer.BatchTimeout = -time.Second }, "writer"},
		{"batch", func(c *Config) { c.Writer.BatchTimeout = 11 * time.Second }, "writer.batch_timeout"},
		{"cmd", func(c *Config) { c.Writer.CmdlogReadTimeout = 5 * time.Second }, "writer.cmdlog_read_timeout"},
		{"iam", func(c *Config) { c.IAM.Timeout = 0 }, "iam"},
		{"device", func(c *Config) { c.Device.Target = "" }, "device"},
		{"active", func(c *Config) { c.ServiceToken.Active = "" }, "service_token.active"},
		{"badKid", func(c *Config) {
			c.ServiceToken.Keys = map[string]ServiceKey{"BAD": c.ServiceToken.Keys["datadev1"]}
			c.ServiceToken.Active = "BAD"
		}, "kid"},
		{"badPem", func(c *Config) { c.ServiceToken.Keys = map[string]ServiceKey{"datadev1": {PrivateKey: "bad pem"}} }, "service_token.keys"},
		{"verifier", func(c *Config) { c.PrincipalToken.Keys = nil }, "principal_token.keys"},
		{"issuer", func(c *Config) { c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{"p": {Service: "other"}} }, "apigw"},
		{"audience", func(c *Config) { c.PrincipalToken.Audience = "wrong" }, "principal_token"},
		{"pagination", func(c *Config) { c.Pagination.PreviousKey = "invalid" }, "pagination"},
		{"response", func(c *Config) { c.Query.MaxResponseBytes = 4 << 20 }, "max_response_bytes"},
		{"queryTimeout", func(c *Config) { c.Query.Timeout = 5 * time.Second }, "query.timeout"},
		{"slots", func(c *Config) { c.Query.ConcurrencyPerTenant = 9 }, "租户"},
		{"requestSlots", func(c *Config) { c.Query.RequestParallelism = 9 }, "租户"},
		{"queryBreaker", func(c *Config) { c.Query.Breaker.OpenDuration = 0 }, "query.breaker"},
		{"dlq", func(c *Config) { c.DLQ.MaxActiveTasks = 4 }, "dlq"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := api
			tc.change(&c)
			require.ErrorContains(t, c.Validate(), tc.want)
		})
	}
}

func TestMigration(t *testing.T) {
	t.Parallel()
	settings := []string{"DB__PASSWORD_FILE=" + filepath.Join(t.TempDir(), "absent"), "MIGRATE__APP_ROLE=my_app"}
	c, err := LoadMigration(configFile, env(settings...))
	require.NoError(t, err)
	assert.False(t, c.IsProd())
	assert.Equal(t, "my_app", c.Migrate.AppRole)
	assert.Equal(t, "data_platform", c.Migrate.PlatformRole)
	_, err = LoadMigration(configFile, env(append(slices.Clip(settings), "MIGRATE__PLATFORM_ROLE=my_app")...))
	require.ErrorContains(t, err, "角色必须不同")
	_, err = LoadMigration(configFile, env("MIGRATE__APP_ROLE=bad.thing"))
	require.Error(t, err)
}

func TestAnalyticsSettings(t *testing.T) {
	t.Parallel()
	vars := settings(t, UnitAPI)
	cfg, err := LoadConfig(configFile, env(vars...))
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, cfg.Scheduler.Timeout)
	require.Len(t, cfg.Internal.Callers["rule"], 3)
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"非法调用方", func(c *Config) { c.Internal.Callers = map[string][]string{"other": {"data:property:aggregate"}} }, "internal.callers"},
		{"野权限", func(c *Config) { c.Internal.Callers = map[string][]string{"rule": {"data:*:*"}} }, "internal.callers"},
		{"非法签发方", func(c *Config) {
			c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{"a": {Service: "rule", PrincipalTypes: []string{"user"}}}
		}, "rule"},
		{"请求时间", func(c *Config) { c.OSS.RequestTimeout = 11 * time.Second }, "oss.request_timeout"},
		{"缺少密钥", func(c *Config) { c.OSS.SecretKey = "" }, "oss.secret_key"},
		{"派发间隔", func(c *Config) { c.Rollup.DispatchInterval = 0 }, "rollup"},
		{"导出限额", func(c *Config) { c.Export.Concurrency = 3 }, "export"},
		{"短签", func(c *Config) { c.Export.DownloadTTL = 10 * time.Minute }, "export"},
		{"调度超时", func(c *Config) { c.Scheduler.Timeout = 3 * time.Second }, "scheduler"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := cfg
			tc.change(&c)
			require.ErrorContains(t, c.Validate(), tc.want)
		})
	}
}
