package conf

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// validConfig 返回能通过校验的开发配置。
func validConfig(t *testing.T) Config {
	t.Helper()
	c := DefaultConfig()
	c.DB.DSN = "postgres://device_app@localhost/iot_device"
	c.DBPlatform.DSN = "postgres://device_platform@localhost/iot_device"
	c.Migrate.DSN = "postgres://device_migrator@localhost/iot_device"
	c.NATS.Servers = []string{"nats://localhost:4222"}
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	c.OSS.Endpoint, c.OSS.AccessKey, c.OSS.SecretKey = "http://localhost:8333", "ak", "sk"
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = ServiceTokenConfig{Active: "devicedev1", Keys: map[string]ServiceKey{
		"devicedev1": {PrivateKey: string(pem)},
	}}
	gw, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(gw.Public().Key)
	require.NoError(t, err)
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		"gw": {PublicKey: string(pub), Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}},
	}
	c.Pagination.Key = strings.Repeat("g", 32)
	return c
}

func TestDefaultsAndValid(t *testing.T) {
	t.Parallel()
	d := DefaultConfig()
	assert.Equal(t, "iot-internal", d.PrincipalToken.Audience)
	assert.Equal(t, "dns:///iam:9000", d.IAM.Target)
	assert.Equal(t, "dns:///product:9000", d.Product.Target)
	assert.Equal(t, time.Second, d.IAM.Timeout)
	assert.Equal(t, time.Second, d.Product.Timeout)
	assert.Equal(t, ratelimit.PerMinute(5), d.Registration.PerIP)
	assert.Equal(t, ratelimit.Limit{Rate: 10, Burst: 50, Period: time.Second}, d.Registration.PerProduct)
	assert.Equal(t, "device", d.NATS.User)
	assert.Equal(t, "device_app", d.Migrate.AppRole)
	assert.Equal(t, "device_platform", d.Migrate.PlatformRole)
	assert.Equal(t, int32(24), d.DB.MaxConns)
	assert.Zero(t, d.DB.StatementTimeout)
	assert.Zero(t, d.DB.LockTimeout)
	assert.Zero(t, d.DB.IdleInTxTimeout)
	assert.Equal(t, int32(2), d.DBPlatform.MaxConns)
	assert.True(t, d.DBPlatform.AllowPlatform)
	assert.Equal(t, int32(8), d.InternalDB.MaxConns)
	assert.Equal(t, 168*time.Hour, d.Scope.ChangeRetention)
	assert.Equal(t, int32(8), d.QueryDB.MaxConns)
	assert.Equal(t, 3*time.Second, d.Query.StatementTimeout)
	assert.Equal(t, 2, d.Query.ConcurrencyPerTenant)
	assert.Equal(t, 500, d.Outbox.BatchSize)
	assert.Equal(t, []string{"dom.device.device.access_revoked"}, d.Outbox.PrioritySubjects)
	assert.Equal(t, 100000, d.Quota.DevicesPerTenant)
	assert.Equal(t, 1000, d.Quota.DeviceGroupsPerTenant)
	assert.Equal(t, 100000, d.Quota.DevicesPerStaticGroup)
	assert.Equal(t, 5, d.Quota.ActiveTasksPerTenant)
	assert.Equal(t, 50, d.Quota.ImportUploadsPerTenantPerDay)
	assert.Equal(t, 20, d.Quota.ExportTasksPerTenantPerDay)
	assert.Equal(t, 10000, d.Import.MaxRows)
	assert.Equal(t, 5*mib, d.Import.MaxBytes)
	assert.Equal(t, 100000, d.Export.MaxRows)
	assert.Equal(t, 30*24*time.Hour, d.Task.Retention)
	assert.Equal(t, time.Hour, d.Task.StuckAfter)
	assert.Equal(t, 15*time.Minute, d.Task.URLTTL)
	assert.Equal(t, 5, d.RateLimit.Batch.Rate)
	assert.Equal(t, 10, d.RateLimit.Batch.Burst)
	assert.Equal(t, time.Second, d.RateLimit.Batch.Period)
	assert.Equal(t, 20, d.RateLimit.SecretDevices.Rate)
	assert.Equal(t, 2000, d.RateLimit.SecretDevices.Burst)
	assert.Equal(t, 2, d.RateLimit.Debug.Rate)
	assert.Equal(t, 10, d.RateLimit.Debug.Burst)
	assert.Equal(t, time.Second, d.RateLimit.Debug.Period)
	assert.Equal(t, int64(1000), d.Broadcast.MaxVersionJump)
	assert.Equal(t, 5*time.Minute, d.ProductCache.TTL)
	assert.Equal(t, 30*time.Second, d.ProductCache.NegativeTTL)
	assert.Equal(t, 50, d.ProductCache.RefreshRate)
	assert.Equal(t, "when_required", d.OSS.Checksum)
	assert.True(t, d.OSS.PathStyle)
	assert.Equal(t, map[string][]string{
		"product":   {PermCountProductDevices},
		"connector": {PermResolveDeviceAuthContext, PermResolveDeviceTargets, PermReportSecurity},
		"rule":      {PermResolveDeviceTargets, PermReadRuleScope, PermWriteRuleShadow, PermGetRuleShadowWrite},
		"alarm":     {PermResolveDeviceTargets},
		"command":   {PermResolveDeviceTargets, PermWriteJobShadow, PermBuildConfigPush},
		"data":      {PermResolveDeviceTargets},
		"push":      {PermResolveDeviceTargets},
		"pki":       {PermResolveDeviceIdentity},
	}, d.Internal.Callers)
	assert.Equal(t, 2, StatusConcurrencyPerPartition)
	assert.Equal(t, 19, d.ConsumerConcurrency(), "8 个分区各两个 device-status + device-dom-product + 两个任务执行者")
	require.Error(t, d.Validate(), "默认配置缺少密钥与连接，不能通过校验")

	c := validConfig(t)
	require.NoError(t, c.Validate())
	assert.False(t, c.IsProd())
}

func TestDerivedPools(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		minConns int32
	}{
		{"min_zero", 0},
		{"min_above_derived_max", 12},
		{"min_equals_business_max", 24},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig(t)
			c.DB.MinConns = tt.minConns
			c.DB.StatementTimeout = 5 * time.Second
			c.QueryDB.MaxConns, c.InternalDB.MaxConns = 6, 7
			require.NoError(t, c.Validate())

			q, in, dek := c.QueryPoolConfig(), c.InternalPoolConfig(), c.DEKPoolConfig()
			assert.Equal(t, int32(6), q.MaxConns)
			assert.Equal(t, c.DB.StatementTimeout, q.StatementTimeout,
				"查询池的连接参数同业务池，query.statement_timeout 由查询池的 Transactor 在事务内设置")
			assert.Equal(t, int32(7), in.MaxConns)
			assert.Equal(t, c.DB.StatementTimeout, in.StatementTimeout)
			assert.Equal(t, int32(dekPoolMaxConns), dek.MaxConns)
			for _, p := range []struct {
				name string
				dsn  string
				min  int32
			}{{"query", q.DSN, q.MinConns}, {"internal", in.DSN, in.MinConns}, {"dek", dek.DSN, dek.MinConns}} {
				assert.Equal(t, c.DB.DSN, p.dsn, "%s 池与业务池同一账号", p.name)
				assert.Zero(t, p.min, "%s 池按需建立", p.name)
			}
			assert.Equal(t, tt.minConns, c.DB.MinConns, "不改动业务池配置")
		})
	}
}

func TestProductCacheOptions(t *testing.T) {
	t.Parallel()
	c := validConfig(t)
	c.ProductCache = ProductCacheConfig{TTL: time.Minute, NegativeTTL: 10 * time.Second, RefreshRate: 7}
	clk := clock.NewFake(time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC))
	reg := prometheus.NewRegistry()
	o := c.ProductCacheOptions(clk, reg)
	assert.Equal(t, time.Minute, o.TTL)
	assert.Equal(t, 10*time.Second, o.NegativeTTL)
	assert.Equal(t, 7, o.RefreshRate)
	assert.Same(t, clk, o.Clock)
	assert.Same(t, reg, o.Registerer)
	assert.Equal(t, productclient.DefaultMaxEntries, o.MaxEntries, "其余取包默认值")
	_, err := productclient.NewCache(nil, o)
	require.Error(t, err)
}

func TestValidateErrors(t *testing.T) {
	t.Parallel()
	// want 是期望触发的那条规则的消息片段：断言具体规则，避免用例因无关规则报错而通过
	tests := []struct {
		name   string
		mutate func(c *Config)
		want   string
	}{
		{"missing_grpc_addr", func(c *Config) { c.GRPC.Addr = "" }, "grpc.addr 不能为空"},
		{"missing_iam_target", func(c *Config) { c.IAM.Target = "" }, "iam.target 不能为空"},
		{"missing_product_target", func(c *Config) { c.Product.Target = "" }, "product.target 不能为空"},
		{"business_pool_allow_platform", func(c *Config) { c.DB.AllowPlatform = true }, "db 不能启用平台模式"},
		{
			"platform_pool_not_platform", func(c *Config) { c.DBPlatform.AllowPlatform = false },
			"db_platform.allow_platform 必须为 true",
		},
		{"missing_platform_dsn", func(c *Config) { c.DBPlatform.DSN = "" }, "db_platform: db.dsn 不能为空"},
		// 默认 8 个分区：消费者 19 + 保留 5 = 24
		{"business_pool_too_small", func(c *Config) { c.DB.MaxConns = 16 }, "db.max_conns 须 ≥ 消费者并发合计 19 + 5 = 24"},
		{
			"business_pool_too_small_for_partitions", func(c *Config) { c.NATS.Partitions = 16 },
			"db.max_conns 须 ≥ 消费者并发合计 35 + 5 = 40",
		},
		{"query_pool_zero", func(c *Config) { c.QueryDB.MaxConns = 0 }, "query_db: db.max_conns 取值 1～1000"},
		{"short_scope_history", func(c *Config) { c.Scope.ChangeRetention = 167 * time.Hour }, "scope.change_retention"},
		{"scope_only_rule", func(c *Config) { c.Internal.Callers["alarm"] = []string{PermReadRuleScope} }, "只允许 rule"},
		{"shadow_only_rule", func(c *Config) { c.Internal.Callers["command"] = []string{PermWriteRuleShadow} }, "只允许 rule"},
		{"job_only_command", func(c *Config) { c.Internal.Callers["rule"] = []string{PermWriteJobShadow} }, "只允许 command"},
		{"request_pool_low", func(c *Config) { c.RequestDB.MaxConns = 11 }, "request_db.max_conns"},
		{"request_pool_high", func(c *Config) { c.RequestDB.MaxConns = 65 }, "request_db.max_conns"},
		{"request_partitions", func(c *Config) { c.NATS.Partitions = 16 }, "request_db.max_conns"},
		{"shadow_limit", func(c *Config) { c.Shadow.WriteLimit.Rate = 11 }, "shadow.write_limit"},
		{"file_limit", func(c *Config) { c.File.InitLimit.Burst = 0 }, "file.init_limit"},
		{"cache_retries", func(c *Config) { c.Cache.MaxRetries = 2 }, "max_retries"},
		{"windows_only_connector", func(c *Config) { c.Internal.Callers["data"] = []string{PermReportSecurity} }, "只允许 connector"},
		{"internal_pool_zero", func(c *Config) { c.InternalDB.MaxConns = 0 }, "internal_db: db.max_conns 取值 1～1000"},
		{"query_timeout_zero", func(c *Config) { c.Query.StatementTimeout = 0 }, "query.statement_timeout 须在 (0, 5s) 内"},
		{
			"query_timeout_not_below_deadline", func(c *Config) { c.Query.StatementTimeout = 5 * time.Second },
			"query.statement_timeout 须在 (0, 5s) 内",
		},
		{
			"query_concurrency_zero", func(c *Config) { c.Query.ConcurrencyPerTenant = 0 },
			"query.concurrency_per_tenant 须在 1～8 之间，实际 0",
		},
		// 查询池放大到 16，只有上限 8 这一条规则会拒绝 9
		{
			"query_concurrency_too_large", func(c *Config) { c.QueryDB.MaxConns, c.Query.ConcurrencyPerTenant = 16, 9 },
			"query.concurrency_per_tenant 须在 1～8 之间，实际 9",
		},
		{
			"query_concurrency_above_pool", func(c *Config) { c.QueryDB.MaxConns, c.Query.ConcurrencyPerTenant = 3, 4 },
			"query.concurrency_per_tenant 不能超过 query_db.max_conns 3，实际 4",
		},
		{"invalid_app_role", func(c *Config) { c.Migrate.AppRole = "bad-role" }, "migrate.app_role: db: 标识符非法"},
		{"empty_platform_role", func(c *Config) { c.Migrate.PlatformRole = "" }, "migrate.platform_role: db: 标识符非法"},
		{"short_pagination_key", func(c *Config) { c.Pagination.Key = "short" }, "pagination.key 长度须 ≥ 32"},
		{"missing_token_issuer", func(c *Config) { c.PrincipalToken.Issuer = "" }, "principal_token：issuer 不能为空"},
		{"token_ttl_too_long", func(c *Config) { c.PrincipalToken.TTL = 2 * time.Minute }, "ttl 须在 (0, 60s] 内"},
		{
			"wrong_audience", func(c *Config) { c.PrincipalToken.Audience = "iot-internal-iam" },
			"principal_token.audience 必须为 iot-internal",
		},
		{"invalid_verifier_key", func(c *Config) {
			c.PrincipalToken.Keys["bad"] = authn.VerifierKeyConfig{PublicKey: "x", Service: "product"}
		}, `principal_token.keys: authn: kid "bad"`},
		{
			"active_service_key_missing", func(c *Config) { c.ServiceToken.Active = "none" },
			"service_token.active 必须指向配置了 private_key 的密钥",
		},
		{
			"invalid_service_kid", func(c *Config) { c.ServiceToken.Keys["Bad-Kid"] = ServiceKey{PrivateKey: "x"} },
			`service_token.keys 的 kid "Bad-Kid" 须为小写字母数字`,
		},
		{
			"service_key_without_private", func(c *Config) { c.ServiceToken.Keys["old1"] = ServiceKey{} },
			"service_token.keys.old1 须配置 private_key",
		},
		{
			"unknown_internal_perm", func(c *Config) { c.Internal.Callers["product"] = []string{"device:device:read"} },
			"internal.callers.product 含非内部权限码 device:device:read",
		},
		{"auth_context_to_non_connector", func(c *Config) {
			c.Internal.Callers["data"] = []string{PermResolveDeviceAuthContext}
		}, "internal.callers.data 不能授予 device:deviceAuthContext:resolve（只允许 connector）"},
		{"identity_to_non_pki", func(c *Config) {
			c.Internal.Callers["command"] = []string{PermResolveDeviceIdentity}
		}, "internal.callers.command 不能授予 device:deviceIdentity:resolve（只允许 pki）"},
		{
			"empty_caller_name", func(c *Config) { c.Internal.Callers[""] = []string{PermResolveDeviceTargets} },
			"internal.callers 的服务名不能为空",
		},
		{"device_quota_zero", func(c *Config) { c.Quota.DevicesPerTenant = 0 }, "quota.devices_per_tenant 须在 1～10000000"},
		{
			"device_quota_too_large", func(c *Config) { c.Quota.DevicesPerTenant = 10000001 },
			"quota.devices_per_tenant 须在 1～10000000 之间，实际 10000001",
		},
		{
			"group_quota_too_large", func(c *Config) { c.Quota.DeviceGroupsPerTenant = 100001 },
			"quota.device_groups_per_tenant 须在 1～100000",
		},
		{
			"member_quota_too_large", func(c *Config) { c.Quota.DevicesPerStaticGroup = 1000001 },
			"quota.devices_per_static_group 须在 1～1000000",
		},
		{
			"active_task_quota_too_large", func(c *Config) { c.Quota.ActiveTasksPerTenant = 101 },
			"quota.active_tasks_per_tenant 须在 1～100",
		},
		{
			"upload_quota_zero", func(c *Config) { c.Quota.ImportUploadsPerTenantPerDay = 0 },
			"quota.import_uploads_per_tenant_per_day 须在 1～10000",
		},
		{
			"export_quota_too_large", func(c *Config) { c.Quota.ExportTasksPerTenantPerDay = 10001 },
			"quota.export_tasks_per_tenant_per_day 须在 1～10000",
		},
		{"import_rows_too_large", func(c *Config) { c.Import.MaxRows = 100001 }, "import.max_rows 须在 1～100000"},
		{
			"import_bytes_too_small", func(c *Config) { c.Import.MaxBytes = 64*kib - 1 },
			"import.max_bytes 须在 65536～67108864 之间，实际 65535",
		},
		{
			"import_bytes_too_large", func(c *Config) { c.Import.MaxBytes = 64*mib + 1 },
			"import.max_bytes 须在 65536～67108864 之间，实际 67108865",
		},
		{"export_rows_too_large", func(c *Config) { c.Export.MaxRows = 1000001 }, "export.max_rows 须在 1～1000000"},
		{"zero_retention", func(c *Config) { c.Task.Retention = 0 }, "task.retention 与 task.stuck_after 须大于 0"},
		{"zero_stuck_after", func(c *Config) { c.Task.StuckAfter = 0 }, "task.retention 与 task.stuck_after 须大于 0"},
		{"url_ttl_too_short", func(c *Config) { c.Task.URLTTL = 59 * time.Second }, "task.url_ttl 须在 1 分钟～1 小时之间"},
		{
			"url_ttl_too_long", func(c *Config) { c.Task.URLTTL = time.Hour + time.Second },
			"task.url_ttl 须在 1 分钟～1 小时之间",
		},
		{
			"cache_ttl_zero", func(c *Config) { c.ProductCache.TTL = 0 },
			"product_cache.ttl 与 product_cache.refresh_rate 须大于 0",
		},
		{
			"cache_refresh_zero", func(c *Config) { c.ProductCache.RefreshRate = 0 },
			"product_cache.ttl 与 product_cache.refresh_rate 须大于 0",
		},
		{
			"cache_negative_too_long", func(c *Config) { c.ProductCache.NegativeTTL = 31 * time.Second },
			"product_cache.negative_ttl 须在 (0, 30s] 内且不超过 ttl",
		},
		{"cache_negative_above_ttl", func(c *Config) {
			c.ProductCache.TTL, c.ProductCache.NegativeTTL = 10*time.Second, 20*time.Second
		}, "product_cache.negative_ttl 须在 (0, 30s] 内且不超过 ttl"},
		{"invalid_debug_limit", func(c *Config) { c.RateLimit.Debug.Burst = 0 }, "ratelimit.debug: INVALID_ARGUMENT"},
		{"registration_ip_period", func(c *Config) { c.Registration.PerIP.Period = time.Second }, "registration.per_ip"},
		{"registration_ip_rate", func(c *Config) { c.Registration.PerIP.Rate = 6001 }, "registration.per_ip"},
		{"registration_ip_burst", func(c *Config) { c.Registration.PerIP.Burst = 0 }, "registration.per_ip"},
		{"registration_pk_period", func(c *Config) { c.Registration.PerProduct.Period = time.Minute }, "registration.per_product"},
		{"registration_pk_rate", func(c *Config) { c.Registration.PerProduct.Rate = 1001 }, "registration.per_product"},
		{"registration_pk_burst", func(c *Config) { c.Registration.PerProduct.Burst = 49 }, "registration.per_product"},
		{"registration_caller", func(c *Config) {
			c.Internal.Callers["data"] = []string{PermAuthorizeRegistration}
		}, "只允许 connector"},
		{"invalid_batch_limit", func(c *Config) { c.RateLimit.Batch.Rate = 0 }, "ratelimit.batch: INVALID_ARGUMENT"},
		{
			"invalid_secret_limit", func(c *Config) { c.RateLimit.SecretDevices.Period = 0 },
			"ratelimit.secret_devices: INVALID_ARGUMENT",
		},
		// burst 低于单次批量查看密钥的上限 500 时，大批量请求必然被 pkg/ratelimit 拒绝，须在启动时失败
		{
			"secret_burst_below_batch", func(c *Config) { c.RateLimit.SecretDevices.Burst = 499 },
			"ratelimit.secret_devices.burst 须 ≥ 单次批量查看密钥的上限 500，实际 499",
		},
		{
			"zero_max_version_jump", func(c *Config) { c.Broadcast.MaxVersionJump = 0 },
			"broadcast.max_version_jump 须在 1～4611686018427387904 之间，实际 0",
		},
		{"missing_nats", func(c *Config) { c.NATS.Servers = nil }, "nats.servers 不能为空"},
		{"missing_oss_endpoint", func(c *Config) { c.OSS.Endpoint = "" }, "oss.endpoint 不能为空"},
		{
			"invalid_priority_subject", func(c *Config) { c.Outbox.PrioritySubjects = []string{"dom.device.>"} },
			"outbox.priority_subjects: mq: 非法的 subject",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig(t)
			tt.mutate(&c)
			assert.ErrorContains(t, c.Validate(), tt.want)
		})
	}
}

func TestValidateBoundaries(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(c *Config)
	}{
		{"lower_bounds", func(c *Config) {
			c.Registration.PerIP.Rate, c.Registration.PerProduct.Rate = 1, 1
			q := &c.Quota
			q.DevicesPerTenant, q.DeviceGroupsPerTenant, q.DevicesPerStaticGroup = 1, 1, 1
			q.ActiveTasksPerTenant, q.ImportUploadsPerTenantPerDay, q.ExportTasksPerTenantPerDay = 1, 1, 1
			c.Import.MaxRows, c.Import.MaxBytes, c.Export.MaxRows = 1, 64*kib, 1
			c.Task.URLTTL, c.Query.ConcurrencyPerTenant, c.QueryDB.MaxConns = time.Minute, 1, 1
			c.Broadcast.MaxVersionJump, c.RateLimit.SecretDevices.Burst = 1, 500
		}},
		{"upper_bounds", func(c *Config) {
			c.Registration.PerIP.Rate, c.Registration.PerProduct.Rate = 6000, 1000
			q := &c.Quota
			q.DevicesPerTenant, q.DeviceGroupsPerTenant, q.DevicesPerStaticGroup = 10000000, 100000, 1000000
			q.ActiveTasksPerTenant, q.ImportUploadsPerTenantPerDay, q.ExportTasksPerTenantPerDay = 100, 10000, 10000
			c.Import.MaxRows, c.Import.MaxBytes, c.Export.MaxRows = 100000, 64*mib, 1000000
			c.Task.URLTTL, c.Query.ConcurrencyPerTenant = time.Hour, 8
			c.ProductCache.NegativeTTL = productclient.MaxNegativeTTL
		}},
		// 消费者合计 19 + 保留 5 = 24，恰好满足
		{"business_pool_exact", func(c *Config) { c.DB.MaxConns = 24 }},
		{"fewer_partitions", func(c *Config) { c.NATS.Partitions, c.DB.MaxConns = 4, 16 }},
		// partitions 未配置时按 pkg/mq 的默认 8 个分区计算
		{"default_partitions", func(c *Config) { c.NATS.Partitions, c.DB.MaxConns = 0, 24 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig(t)
			tt.mutate(&c)
			require.NoError(t, c.Validate())
		})
	}
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	_, err := LoadConfig("", conf2Environ(map[string]string{}))
	require.Error(t, err, "缺少必填配置")
	assert.Equal(t, DevSecretFingerprints, SecretPolicy().DenySHA256)
}

func TestRegistrationConfig(t *testing.T) {
	t.Parallel()
	vars := composeEnviron(t)
	vars[EnvPrefix+"REGISTRATION__PER_IP__RATE"] = "6"
	vars[EnvPrefix+"REGISTRATION__PER_PRODUCT__BURST"] = "60"
	cfg, err := LoadConfig(deviceYAMLPath, conf2Environ(vars))
	require.NoError(t, err)
	require.Equal(t, ratelimit.Limit{Rate: 6, Burst: 5, Period: time.Minute}, cfg.Registration.PerIP)
	require.Equal(t, ratelimit.Limit{Rate: 10, Burst: 60, Period: time.Second}, cfg.Registration.PerProduct)
}

// 本地全栈的文件位置（相对本包目录）。
const (
	envExamplePath = "../../../deploy/compose/.env.example"
	deviceYAMLPath = "../../../configs/device.yaml"
)

// devSecretVars 是 .env.example 中注入 device 的固定开发值（与 DevSecretFingerprints 一一对应）。
var devSecretVars = []string{
	"IOT_VALKEY_DEVICE_PASSWORD",
	"IOT_PG_APP_PASSWORD", "IOT_PG_PLATFORM_PASSWORD", "IOT_PG_MIGRATOR_PASSWORD", "IOT_NATS_DEVICE_PASSWORD",
	"IOT_DEVICE_KEK", "IOT_DEVICE_PAGINATION_KEY", "IOT_S3_DEVICE_SECRET_KEY",
}

// devPlainVars 是 .env.example 中 device 段不属于密钥的变量（端口与 S3 access key），不登记指纹。
var devPlainVars = []string{"IOT_DEVICE_GRPC_PORT", "IOT_DEVICE_ADMIN_PORT", "IOT_S3_DEVICE_ACCESS_KEY"}

// devicePrefixes 是 device 段变量的前缀：服务前缀之外，NATS 口令与 S3 身份也只属于 device。
var devicePrefixes = []string{"IOT_DEVICE_", "IOT_NATS_DEVICE_", "IOT_S3_DEVICE_", "IOT_VALKEY_DEVICE_"}

// readEnvExample 解析 .env.example 的 KEY=VALUE 行（忽略注释与空行）。
func readEnvExample(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(envExamplePath)
	require.NoError(t, err)
	vals := map[string]string{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		require.True(t, ok, "非法的行：%s", line)
		vals[k] = v
	}
	return vals
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestDevSecretFingerprintsMatchEnvExample(t *testing.T) {
	t.Parallel()
	vals := readEnvExample(t)
	got := make([]string, 0, len(devSecretVars))
	for _, name := range devSecretVars {
		v, ok := vals[name]
		require.True(t, ok, ".env.example 缺少 %s", name)
		require.NotEmpty(t, v, name)
		got = append(got, sha256Hex(v))
	}
	// 双向一致：.env.example 中的开发值都已登记，登记的指纹也都对应现存的开发值（没有过期条目）
	assert.ElementsMatch(t, got, DevSecretFingerprints)
	// .env.example 中 device 段的变量（含 NATS 口令与 S3 身份）要么登记了指纹，要么是明确列出的非密钥变量
	allowed := append(slices.Clone(devSecretVars), devPlainVars...)
	for name := range vals {
		if slices.ContainsFunc(devicePrefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			assert.Contains(t, allowed, name, "%s 未登记指纹", name)
		}
	}
	for _, name := range devPlainVars {
		assert.Contains(t, vals, name)
	}
}

// composeEnviron 按 compose 的写法以 *_FILE 注入 secret：值取自 .env.example，密钥对临时生成
// （对应 make env 调用 iotctl jwt keypair 生成的文件）；S3 access key 不是密钥，以普通环境变量注入。
func composeEnviron(t *testing.T) map[string]string {
	t.Helper()
	vals := readEnvExample(t)
	dir := t.TempDir()
	files := map[string]string{
		"DB__PASSWORD":          vals["IOT_PG_APP_PASSWORD"],
		"DB_PLATFORM__PASSWORD": vals["IOT_PG_PLATFORM_PASSWORD"],
		"MIGRATE__PASSWORD":     vals["IOT_PG_MIGRATOR_PASSWORD"],
		"NATS__PASSWORD":        vals["IOT_NATS_DEVICE_PASSWORD"],
		"CACHE__PASSWORD":       vals["IOT_VALKEY_DEVICE_PASSWORD"],
		"KMS__LOCAL__KEYS":      vals["IOT_DEVICE_KEK"],
		"PAGINATION__KEY":       vals["IOT_DEVICE_PAGINATION_KEY"],
		"OSS__SECRET_KEY":       vals["IOT_S3_DEVICE_SECRET_KEY"],
	}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := k.MarshalPEM()
	require.NoError(t, err)
	files["SERVICE_TOKEN__KEYS__DEVICEDEV1__PRIVATE_KEY"] = string(priv)
	for _, kid := range []string{
		"APIGWDEV1", "PRODUCTDEV1", "PKIDEV1", "DATADEV1", "CONNECTORDEV1",
		"COMMANDDEV1", "PUSHDEV1", "RULEDEV1", "ALARMDEV1",
	} {
		sk, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
		require.NoError(t, err)
		files["PRINCIPAL_TOKEN__KEYS__"+kid+"__PUBLIC_KEY"] = string(pub)
	}
	environ := map[string]string{EnvPrefix + "OSS__ACCESS_KEY": vals["IOT_S3_DEVICE_ACCESS_KEY"]}
	for key, v := range files {
		path := filepath.Join(dir, strings.ToLower(key))
		require.NoError(t, os.WriteFile(path, []byte(v), 0o600))
		environ[EnvPrefix+key+"_FILE"] = path
	}
	return environ
}

func TestComposeConfigAndDevSecretsRejectedInProd(t *testing.T) {
	t.Parallel()
	vars := composeEnviron(t)
	cfg, err := LoadConfig(deviceYAMLPath, conf2Environ(vars))
	require.NoError(t, err, "configs/device.yaml 与 compose 注入的 secret 应能通过开发环境校验")
	assert.False(t, cfg.IsProd())
	assert.Equal(t, []string{"valkey:6379"}, cfg.Cache.Addrs)
	assert.Equal(t, "device", cfg.Cache.Username)
	assert.Equal(t, "dev-valkey-device", cfg.Cache.Password)
	assert.Equal(t, int32(16), cfg.RequestPoolConfig().MaxConns)
	assert.Equal(t, QuotaCacheConfig{TTL: 5 * time.Minute, Capacity: 20000}, cfg.QuotaCache)
	vars[EnvPrefix+"APP__ENV"] = "staging"
	_, err = LoadConfig(deviceYAMLPath, conf2Environ(vars))
	require.ErrorContains(t, err, "预发布环境密钥检查未通过")
	assert.Contains(t, err.Error(), "nats.password")
	assert.NotEmpty(t, cfg.ServiceToken.Keys[cfg.ServiceToken.Active].PrivateKey)
	require.Len(t, cfg.PrincipalToken.Keys, 9)
	assert.Equal(t, "apigw", cfg.PrincipalToken.Keys["apigwdev1"].Service)
	assert.Equal(t, []string{"user", "app", "service"}, cfg.PrincipalToken.Keys["apigwdev1"].PrincipalTypes)
	for kid, svc := range map[string]string{
		"productdev1": "product", "pkidev1": "pki", "datadev1": "data", "connectordev1": "connector",
		"commanddev1": "command", "pushdev1": "push", "ruledev1": "rule", "alarmdev1": "alarm",
	} {
		assert.Equal(t, svc, cfg.PrincipalToken.Keys[kid].Service, kid)
		assert.Equal(t, []string{"service"}, cfg.PrincipalToken.Keys[kid].PrincipalTypes, kid)
	}
	assert.Equal(t, "device", cfg.NATS.User)
	assert.Equal(t, "dev-s3-device", cfg.OSS.AccessKey)
	assert.Equal(t, int32(24), cfg.DB.MaxConns)
	assert.Equal(t, DefaultConfig().RateLimit.Debug, cfg.RateLimit.Debug)
	assert.Equal(t, []string{"dom.device.device.access_revoked"}, cfg.Outbox.PrioritySubjects)

	// 生产环境由 conf.Load 执行同样的检查：.env.example 的开发值全部被拒绝。KEK 没有开发前缀，只能由指纹拦截
	err = pkgconf.CheckSecrets(cfg, SecretPolicy())
	require.Error(t, err)
	for _, path := range []string{
		"db.password", "db_platform.password", "migrate.password", "nats.password", "kms.local.keys",
		"pagination.key", "oss.secret_key",
	} {
		assert.Contains(t, err.Error(), path+": ", path)
	}
	assert.Contains(t, err.Error(), "kms.local.keys: 命中禁止使用的密钥指纹")

	// 对照：随机 KEK 不会被指纹拦截
	cfg.KMS.Local.Keys = crypto.FormatKeyringEntry(1, crypto.GenerateKey())
	err = pkgconf.CheckSecrets(cfg, SecretPolicy())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "kms.local.keys")
}

func TestTopologySettings(t *testing.T) {
	t.Parallel()
	vars := composeEnviron(t)
	vars[EnvPrefix+"QUOTA_CACHE__CAPACITY"] = "3210"
	vars[EnvPrefix+"QUOTA_CACHE__TTL"] = "2m"
	cfg, err := LoadConfig(deviceYAMLPath, conf2Environ(vars))
	require.NoError(t, err)
	assert.Equal(t, QuotaCacheConfig{TTL: 2 * time.Minute, Capacity: 3210}, cfg.QuotaCache)
	cfg.QuotaCache = QuotaCacheConfig{}
	require.ErrorContains(t, cfg.Validate(), "quota_cache.capacity")
	require.ErrorContains(t, cfg.Validate(), "quota_cache.ttl")
	for name, perm := range map[string]string{"alarm": PermReadDeviceGateway, "connector": PermCheckAttachedProducts, "processor": PermResolveSubDevices} {
		cfg.Internal.Callers = map[string][]string{name: {perm}}
		require.NoError(t, cfg.validateInternal())
		cfg.Internal.Callers["rogue"] = []string{perm}
		require.ErrorContains(t, cfg.validateInternal(), name)
	}
}

// conf2Environ 返回只包含给定变量的环境（隔离测试进程的真实环境变量）。
func conf2Environ(vars map[string]string) pkgconf.Option {
	return pkgconf.WithEnviron(func() []string {
		out := make([]string, 0, len(vars))
		for k, v := range vars {
			out = append(out, k+"="+v)
		}
		return out
	})
}

// 迁移作业可共用服务 YAML，文件读取、强口令和指纹检查只针对作业配置。
func TestLoadMigration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secret, deny := filepath.Join(dir, "migration"), filepath.Join(dir, "deny")
	strong := rand.Text()
	dev := readEnvExample(t)["IOT_PG_MIGRATOR_PASSWORD"]
	require.NotEmpty(t, dev)
	for _, env := range []string{"staging", "prod"} {
		require.NoError(t, os.WriteFile(deny, []byte(sha256Hex(dev)+"\n"), 0o600))
		source := pkgconf.WithEnviron(func() []string {
			return []string{
				EnvPrefix + "APP__ENV=" + env,
				EnvPrefix + "APP__DEV_SECRET_SHA256_FILE=" + deny,
				EnvPrefix + "MIGRATE__PASSWORD_FILE=" + secret,
				EnvPrefix + "MIGRATE__APP_ROLE=custom_app",
				EnvPrefix + "MIGRATE__PLATFORM_ROLE=custom_platform",
				EnvPrefix + "DB__PASSWORD_FILE=" + secret + "-missing",
				EnvPrefix + "NATS__PASSWORD_FILE=" + secret + "-missing",
				EnvPrefix + "KMS__LOCAL__KEYS_FILE=" + secret + "-missing",
				EnvPrefix + "MIGRATE_OTHER__TOKEN_FILE=" + secret + "-missing",
			}
		})
		require.NoError(t, os.WriteFile(secret, []byte(strong+"\n"), 0o600))
		cfg, err := LoadMigration(deviceYAMLPath, source)
		require.NoError(t, err)
		assert.Equal(t, env == "prod", cfg.IsProd())
		assert.Equal(t, Name, cfg.App.Name)
		assert.Equal(t, strong, cfg.Migrate.Password)
		assert.Equal(t, "custom_app", cfg.Migrate.AppRole)
		assert.Equal(t, "custom_platform", cfg.Migrate.PlatformRole)
		assert.Contains(t, cfg.Migrate.DSN, Name+"_migrator")
		// 强口令也须遵守部署时附加的密钥指纹清单。
		require.NoError(t, os.WriteFile(deny, []byte(sha256Hex(strong)+"\n"), 0o600))
		_, err = LoadMigration(deviceYAMLPath, source)
		require.ErrorContains(t, err, "指纹")
		assert.NotContains(t, err.Error(), strong)
		for _, pw := range []string{"short", dev} {
			require.NoError(t, os.WriteFile(secret, []byte(pw), 0o600))
			_, err := LoadMigration(deviceYAMLPath, source)
			require.ErrorContains(t, err, "密钥检查")
			assert.NotContains(t, err.Error(), pw)
		}
	}
}

func TestMigrationConfig(t *testing.T) {
	t.Parallel()
	empty := conf2Environ(nil)
	cfg, err := LoadMigration(deviceYAMLPath, empty)
	require.NoError(t, err)
	assert.Equal(t, Name+"_app", cfg.Migrate.AppRole)
	assert.Equal(t, Name+"_platform", cfg.Migrate.PlatformRole)
	assert.Equal(t, 15*time.Minute, cfg.Migrate.StatementTimeout)
	_, err = LoadMigration("", empty)
	require.ErrorContains(t, err, "dsn")
	for _, key := range []string{"APP__ENV", "MIGRATE__APP_ROLE", "MIGRATE__PLATFORM_ROLE", "MIGRATE__PASSWORD_FILE"} {
		_, err = LoadMigration(deviceYAMLPath, conf2Environ(map[string]string{EnvPrefix + key: "invalid-value"}))
		require.Error(t, err, key)
	}
}
