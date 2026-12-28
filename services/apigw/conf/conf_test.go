package conf

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

func signingKeyPEM(t *testing.T) string {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	return string(pem)
}

// validConfig 返回能通过校验的开发配置。
func validConfig(t *testing.T) Config {
	t.Helper()
	c := DefaultConfig()
	c.JWKS.URL = "http://iam:8080/.well-known/jwks.json"
	c.NATS.Servers = []string{"nats://localhost:4222"}
	c.PrincipalToken.Keys = map[string]SigningKeyConfig{"apigwdev1": {PrivateKey: signingKeyPEM(t)}}
	return c
}

func TestDefaultsAndValid(t *testing.T) {
	t.Parallel()
	d := DefaultConfig()
	assert.Equal(t, Name, d.App.Name)
	assert.Equal(t, ":8080", d.HTTP.Addr)
	assert.Equal(t, "dns:///iam:9000", d.Backends["iam"].Target)
	assert.Equal(t, 1, d.Backends["iam"].MaxAttempts, "北向不重试")
	assert.Equal(t, "dns:///product:9000", d.Backends["product"].Target)
	assert.Equal(t, 1, d.Backends["product"].MaxAttempts, "北向不重试")
	assert.Equal(t, "dns:///device:9000", d.Backends["device"].Target)
	assert.Equal(t, 1, d.Backends["device"].MaxAttempts, "北向不重试")
	assert.Equal(t, "dns:///pki:9000", d.Backends["pki"].Target)
	assert.Equal(t, 1, d.Backends["pki"].MaxAttempts, "证书签发不自动重试")
	assert.Equal(t, 36*time.Second, d.HTTP.ShutdownTimeout)
	assert.Equal(t, 40*time.Second, d.App.Shutdown.Timeout)
	assert.Equal(t, 33*time.Second, d.MaxRequestTimeout())
	for name, host := range map[string]string{
		"connector": "connector", "processor": "processor", "data": "data-api", "command": "command",
		"rule": "rule-eval", "alarm": "alarm", "notify": "notify-api",
	} {
		assert.Equal(t, "dns:///"+host+":9000", d.Backends[name].Target)
		assert.Equal(t, 1, d.Backends[name].MaxAttempts)
	}
	assert.Len(t, d.Backends, 11, "键集合与后端登记表一致（server.checkBackendConfig）")
	assert.Equal(t, time.Second, d.IAMInternal.Timeout)
	assert.Equal(t, 3, d.IAMInternal.MaxAttempts)
	assert.Equal(t, 200*time.Millisecond, d.Cache.ReadTimeout)
	assert.Equal(t, Name, d.Cache.Username)
	assert.Equal(t, Name, d.NATS.User)
	assert.Equal(t, int64(4*MiB), d.Gateway.MaxBodyBytes)
	assert.Equal(t, ratelimit.Limit{Rate: 60, Burst: 20, Period: time.Minute}, d.RateLimit.AnonymousIP)
	assert.Contains(t, d.Gateway.CORS.AllowedHeaders, "X-Tenant-Id")
	assert.Contains(t, d.Gateway.CORS.ExposedHeaders, "Idempotent-Replayed")
	require.Error(t, d.Validate(), "默认配置缺少 JWKS 地址与签名密钥，不能通过校验")

	c := validConfig(t)
	require.NoError(t, c.Validate())
	assert.False(t, c.IsProd())
	c.Revocation.Consumer.HandleTimeout = 24 * time.Second
	require.NoError(t, c.Validate(), "handle_timeout 恰为 ack_wait 的 80%")
	c.PrincipalToken.Keys["apigwold1"] = SigningKeyConfig{PublicKey: "pem"}
	require.NoError(t, c.Validate(), "轮换过渡期的旧 kid 可只有公钥")

	// 恰在取值边界上的配置通过校验
	b := validConfig(t)
	b.Gateway.RequestTimeout = 30 * time.Second
	b.HTTP.WriteTimeout = time.Minute
	b.Gateway.MaxBodyBytes = KiB
	b.StateStore.WAITAOFTimeout = 1100 * time.Millisecond
	require.NoError(t, b.Validate(), "request_timeout 30s、max_body_bytes 1 KiB、waitaof_timeout 1100ms 都在范围内")

	// 生产环境：开启持久性要求与可信代理后通过
	p := validConfig(t)
	p.App.Env = app.EnvProd
	p.StateStore.DurableReplicas = 1
	p.Gateway.TrustedProxies = []string{"10.0.0.0/8"}
	p.Gateway.CORS.AllowedOrigins = []string{"https://console.example.com"}
	require.NoError(t, p.Validate())
	assert.True(t, p.IsProd())
}

func TestMinRetryWindow(t *testing.T) {
	t.Parallel()
	d := DefaultConfig()
	// 0.5 + 1 + 2 + 2.5 × 496 = 1243.5 秒 ≥ entry_ttl（20 分钟）
	assert.Equal(t, 1243500*time.Millisecond, d.Revocation.Consumer.MinRetryWindow())
	// apigw-dom-tenant：0.5 + 1 + 2 + 4 + 8 + 15 × 234 = 3525.5 秒（名义约 2 小时）
	assert.Equal(t, 3525500*time.Millisecond, d.TenantState.Consumer.MinRetryWindow())
	assert.Zero(t, ConsumerConfig{MaxDeliver: 1, RetryBase: time.Second, RetryMax: time.Second}.MinRetryWindow())

	// 默认退避与 entry_ttl（20 分钟）下的边界：482 次为 1198.5 秒，不通过；483 次为 1201 秒，通过
	c := validConfig(t)
	c.Revocation.Consumer.MaxDeliver = 482
	assert.Equal(t, 1198500*time.Millisecond, c.Revocation.Consumer.MinRetryWindow())
	assert.ErrorContains(t, c.Validate(), "累计重投退避")
	c.Revocation.Consumer.MaxDeliver = 483
	assert.Equal(t, 1201*time.Second, c.Revocation.Consumer.MinRetryWindow())
	assert.NoError(t, c.Validate())
}

// TestValidateErrors 逐项触发校验：want 只出现在目标校验的错误信息中，用例之间不会互相掩盖。
func TestValidateErrors(t *testing.T) {
	t.Parallel()
	const (
		reqTimeout  = "gateway.request_timeout 须在"
		maxBody     = "gateway.max_body_bytes"
		backend     = "backends.iam："
		iamInternal = "iam_internal："
		jwks        = "jwks：url"
		userToken   = "user_token："
		principal   = "principal_token：issuer"
		replicas    = "state_store.durable_replicas"
		waitaof     = "state_store.waitaof_timeout"
		epochSkew   = "revocation.epoch_skew"
		pageSize    = "tenant_state.page_size"
		unknownWait = "tenant_state.unknown_wait"
		resync      = "tenant_state.resync_interval"
		akCache     = "access_key_cache"
		revConsumer = "revocation.consumer 参数非法"
		tenConsumer = "tenant_state.consumer 参数非法"
		limitParams = "ratelimit.valkey_timeout"
		idemTTL     = "idempotency.ttl"
		idemResp    = "idempotency.max_response_bytes"
		idemBudgets = "idempotency：tenant_budget"
	)
	setBackend := func(c *Config, f func(b *BackendConfig)) {
		b := c.Backends["iam"]
		f(&b)
		c.Backends["iam"] = b
	}
	type tc struct {
		mutate func(c *Config)
		want   string
	}
	cases := map[string]tc{
		"缺少监听地址":     {func(c *Config) { c.HTTP.Addr = "" }, "http.addr"},
		"写超时不大于截止时间": {func(c *Config) { c.HTTP.WriteTimeout = c.MaxRequestTimeout() }, "http.write_timeout"},
		"截止时间超过上限": {func(c *Config) {
			c.Gateway.RequestTimeout = 31 * time.Second
			c.HTTP.WriteTimeout = 2 * time.Minute
		}, reqTimeout},
		"截止时间低于下限":          {func(c *Config) { c.Gateway.RequestTimeout = 500 * time.Millisecond }, reqTimeout},
		"请求体上限过大":           {func(c *Config) { c.Gateway.MaxBodyBytes = 64 * MiB }, maxBody},
		"请求体上限略超上限":         {func(c *Config) { c.Gateway.MaxBodyBytes = 33 * MiB }, maxBody},
		"请求体上限过小":           {func(c *Config) { c.Gateway.MaxBodyBytes = 512 }, maxBody},
		"可信代理不是 CIDR":       {func(c *Config) { c.Gateway.TrustedProxies = []string{"10.0.0.1"} }, "gateway.trusted_proxies 含非法"},
		"允许携带凭据":            {func(c *Config) { c.Gateway.CORS.AllowCredentials = true }, "gateway.cors.allow_credentials"},
		"HTTP 退出早于 command": {func(c *Config) { c.HTTP.ShutdownTimeout = 15 * time.Second }, "http.shutdown_timeout"},
		"HTTP 退出等于最大截止时间":   {func(c *Config) { c.HTTP.ShutdownTimeout = c.MaxRequestTimeout() }, "http.shutdown_timeout"},
		"进程退出等于 HTTP 退出":    {func(c *Config) { c.App.Shutdown.Timeout = c.HTTP.ShutdownTimeout }, "app.shutdown.timeout"},
		"没有后端":              {func(c *Config) { c.Backends = nil }, "backends 不能为空"},
		"后端重试为负":            {func(c *Config) { setBackend(c, func(b *BackendConfig) { b.MaxAttempts = -1 }) }, backend},
		"后端重试":              {func(c *Config) { setBackend(c, func(b *BackendConfig) { b.MaxAttempts = 3 }) }, backend},
		"后端缺少地址":            {func(c *Config) { c.Backends["iam"] = BackendConfig{} }, backend},
		"后端超时为负":            {func(c *Config) { setBackend(c, func(b *BackendConfig) { b.Timeout = -1 }) }, backend},
		"iam_internal 缺少地址": {func(c *Config) { c.IAMInternal.Target = "" }, iamInternal},
		"iam_internal 超时为零": {func(c *Config) { c.IAMInternal.Timeout = 0 }, iamInternal},
		"iam_internal 不尝试":  {func(c *Config) { c.IAMInternal.MaxAttempts = 0 }, iamInternal},
		"缺少 JWKS 地址":        {func(c *Config) { c.JWKS.URL = "" }, jwks},
		"JWKS 刷新周期为零":       {func(c *Config) { c.JWKS.RefreshInterval = 0 }, jwks},
		"JWKS 最小间隔为零":       {func(c *Config) { c.JWKS.MinRefreshInterval = 0 }, jwks},
		"JWKS 最长沿用为零":       {func(c *Config) { c.JWKS.MaxStale = 0 }, jwks},
		"JWKS 超时为零":         {func(c *Config) { c.JWKS.Timeout = 0 }, jwks},
		"JWKS 缓存时长":         {func(c *Config) { c.JWKSMaxAge = 0 }, "jwks_max_age"},
		"用户令牌 ttl 过长": {func(c *Config) {
			// 同时放大 entry_ttl，使「entry_ttl ≥ ttl + leeway」不报错；累计重投校验会报错，want 只匹配目标校验
			c.UserToken.TTL = 2 * time.Hour
			c.Revocation.EntryTTL = c.UserToken.TTL + time.Hour
		}, userToken},
		"用户令牌缺少签发者":       {func(c *Config) { c.UserToken.Issuer = "" }, userToken},
		"用户令牌缺少受众":        {func(c *Config) { c.UserToken.Audience = "" }, userToken},
		"用户令牌 ttl 为零":     {func(c *Config) { c.UserToken.TTL = 0 }, userToken},
		"用户令牌 leeway 为负":  {func(c *Config) { c.UserToken.Leeway = -1 }, userToken},
		"内部令牌 ttl 超过 60s": {func(c *Config) { c.PrincipalToken.TTL = 2 * time.Minute }, principal},
		"内部令牌 ttl 为零":     {func(c *Config) { c.PrincipalToken.TTL = 0 }, principal},
		"内部令牌缺少签发者":       {func(c *Config) { c.PrincipalToken.Issuer = "" }, principal},
		"内部令牌 leeway 为负":  {func(c *Config) { c.PrincipalToken.Leeway = -1 }, principal},
		"active 没有私钥":     {func(c *Config) { c.PrincipalToken.Active = "none" }, "principal_token.active"},
		"kid 含大写": {
			func(c *Config) { c.PrincipalToken.Keys["Old"] = SigningKeyConfig{PublicKey: "x"} }, "principal_token.keys 的 kid",
		},
		"密钥为空":         {func(c *Config) { c.PrincipalToken.Keys["old"] = SigningKeyConfig{} }, "principal_token.keys.old"},
		"签名时间窗过长":      {func(c *Config) { c.AKSK.Window = time.Hour }, "aksk.window"},
		"签名时间窗过短":      {func(c *Config) { c.AKSK.Window = 30 * time.Second }, "aksk.window"},
		"副本数过多":        {func(c *Config) { c.StateStore.DurableReplicas = 6 }, replicas},
		"副本数为负":        {func(c *Config) { c.StateStore.DurableReplicas = -1 }, replicas},
		"WAITAOF 超时过短": {func(c *Config) { c.StateStore.WAITAOFTimeout = time.Second }, waitaof},
		"WAITAOF 超时过长": {func(c *Config) { c.StateStore.WAITAOFTimeout = 6 * time.Second }, waitaof},
		"吊销条目短于令牌寿命":   {func(c *Config) { c.Revocation.EntryTTL = 10 * time.Minute }, "须 ≥ user_token.ttl"},
		"纪元余量过大":       {func(c *Config) { c.Revocation.EpochSkew = time.Minute }, epochSkew},
		"纪元余量为负":       {func(c *Config) { c.Revocation.EpochSkew = -1 }, epochSkew},
		"连接池过小":        {func(c *Config) { c.Cache.PoolSize = 3 }, "cache.pool_size"},
		"页大小过大":        {func(c *Config) { c.TenantState.PageSize = 2000 }, pageSize},
		"页大小为零":        {func(c *Config) { c.TenantState.PageSize = 0 }, pageSize},
		"重建间隔为零":       {func(c *Config) { c.TenantState.RebuildMinInterval = 0 }, pageSize},
		"未知租户等待过长":     {func(c *Config) { c.TenantState.UnknownWait = 5 * time.Second }, unknownWait},
		"未知租户等待过短":     {func(c *Config) { c.TenantState.UnknownWait = 50 * time.Millisecond }, unknownWait},
		"对账间隔过短":       {func(c *Config) { c.TenantState.ResyncInterval = time.Second }, resync},
		"对账间隔过长":       {func(c *Config) { c.TenantState.ResyncInterval = 2 * time.Hour }, resync},
		"跳变上限":         {func(c *Config) { c.TenantState.MaxVersionJump = 0 }, resync},
		"AK 缓存 ttl 过长": {func(c *Config) { c.AccessKeyCache.TTL = 2 * time.Minute }, akCache},
		"AK 缓存 ttl 过短": {func(c *Config) { c.AccessKeyCache.TTL = 500 * time.Millisecond }, akCache},
		"AK 缓存容量为零":    {func(c *Config) { c.AccessKeyCache.MaxEntries = 0 }, akCache},
		// 消费者用例改 tenant_state 一侧，不影响 revocation.consumer 的累计重投校验
		"消费者处理超时超过 80%":     {func(c *Config) { c.Revocation.Consumer.HandleTimeout = 25 * time.Second }, revConsumer},
		"消费者 ack_wait 为零":   {func(c *Config) { c.TenantState.Consumer.AckWait = 0 }, tenConsumer},
		"消费者处理超时为零":         {func(c *Config) { c.TenantState.Consumer.HandleTimeout = 0 }, tenConsumer},
		"消费者投递次数为零":         {func(c *Config) { c.TenantState.Consumer.MaxDeliver = 0 }, tenConsumer},
		"消费者批量为零":           {func(c *Config) { c.TenantState.Consumer.BatchSize = 0 }, tenConsumer},
		"消费者并发为零":           {func(c *Config) { c.TenantState.Consumer.Concurrency = 0 }, tenConsumer},
		"在途上限过小":            {func(c *Config) { c.TenantState.Consumer.MaxAckPending = 1 }, tenConsumer},
		"退避起点为零":            {func(c *Config) { c.TenantState.Consumer.RetryBase = 0 }, tenConsumer},
		"退避上限小于起点":          {func(c *Config) { c.TenantState.Consumer.RetryMax = 500 * time.Millisecond }, tenConsumer},
		"退避上限超过 5 分钟":       {func(c *Config) { c.TenantState.Consumer.RetryMax = 10 * time.Minute }, tenConsumer},
		"累计重投不覆盖 entry_ttl": {func(c *Config) { c.Revocation.Consumer.MaxDeliver = 10 }, "累计重投退避"},
		"限额非法":              {func(c *Config) { c.RateLimit.User.Rate = 0 }, "ratelimit.user"},
		"降级除数为零":            {func(c *Config) { c.RateLimit.DegradedDivisor = 0 }, limitParams},
		"Valkey 限流超时为零":     {func(c *Config) { c.RateLimit.ValkeyTimeout = 0 }, limitParams},
		"进程内限流容量为零":         {func(c *Config) { c.RateLimit.LocalCapacity = 0 }, limitParams},
		"幂等 ttl 过短":         {func(c *Config) { c.Idempotency.TTL = time.Minute }, idemTTL},
		"幂等 ttl 过长":         {func(c *Config) { c.Idempotency.TTL = 73 * time.Hour }, idemTTL},
		"响应体上限过大":           {func(c *Config) { c.Idempotency.MaxResponseBytes = MiB }, idemResp},
		"响应体上限过小":           {func(c *Config) { c.Idempotency.MaxResponseBytes = 512 }, idemResp},
		"租户预算过小":            {func(c *Config) { c.Idempotency.TenantBudget = 512 * KiB }, idemBudgets},
		"全局预算过大":            {func(c *Config) { c.Idempotency.GlobalBudget = 4 * GiB }, idemBudgets},
		"全局预算小于租户预算": {func(c *Config) {
			c.Idempotency.TenantBudget = 64 * MiB
			c.Idempotency.GlobalBudget = 32 * MiB
		}, idemBudgets},
		"租户预算过大": {func(c *Config) {
			c.Idempotency.TenantBudget = 300 * MiB
			c.Idempotency.GlobalBudget = GiB
		}, idemBudgets},
		"缓存配置非法":    {func(c *Config) { c.Cache.Addrs = nil }, "cache.addrs"},
		"NATS 配置非法": {func(c *Config) { c.NATS.Servers = nil }, "nats.servers"},
		"生产信任全部地址": {func(c *Config) {
			c.App.Env = app.EnvProd
			c.StateStore.DurableReplicas = 1
			c.Gateway.TrustedProxies = []string{"0.0.0.0/0"}
		}, "生产环境 gateway.trusted_proxies"},
		"生产 CORS 通配": {func(c *Config) {
			c.App.Env = app.EnvProd
			c.StateStore.DurableReplicas = 1
			c.Gateway.CORS.AllowedOrigins = []string{"*"}
		}, "生产环境 gateway.cors.allowed_origins"},
		"生产未要求副本落盘": {func(c *Config) { c.App.Env = app.EnvProd }, replicas},
	}
	for name, tc := range cases {
		c := validConfig(t)
		tc.mutate(&c)
		assert.ErrorContains(t, c.Validate(), tc.want, name)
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

func TestBackendTimeouts(t *testing.T) {
	t.Parallel()
	cfg := validConfig(t)
	cfg.Gateway.RequestTimeout = 8 * time.Second
	iam, ok := cfg.Backend("iam")
	require.True(t, ok)
	assert.Equal(t, cfg.Gateway.RequestTimeout, iam.RequestTimeout)
	command, ok := cfg.Backend("command")
	require.True(t, ok)
	assert.Equal(t, 33*time.Second, command.RequestTimeout)
	for _, tc := range []struct {
		timeout, longest time.Duration
	}{
		{time.Second, 8 * time.Second}, {35 * time.Second, 35 * time.Second}, {0, 33 * time.Second},
	} {
		command.RequestTimeout = tc.timeout
		cfg.Backends["command"] = command
		require.NoError(t, cfg.Validate())
		assert.Equal(t, tc.longest, cfg.MaxRequestTimeout())
	}
	for _, timeout := range []time.Duration{500 * time.Millisecond, 36 * time.Second} {
		command.RequestTimeout = timeout
		cfg.Backends["command"] = command
		require.ErrorContains(t, cfg.Validate(), "backends.command.request_timeout")
	}
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	_, err := LoadConfig("", conf2Environ(map[string]string{}))
	require.Error(t, err, "缺少必填配置")
	assert.Equal(t, DevSecretFingerprints, SecretPolicy().DenySHA256)

	keyFile := filepath.Join(t.TempDir(), "apigwdev1.key")
	require.NoError(t, os.WriteFile(keyFile, []byte(signingKeyPEM(t)+"\n"), 0o600))
	cfg, err := LoadConfig("", conf2Environ(map[string]string{
		"IOT_APIGW_JWKS__URL":                                          "http://iam:8080/.well-known/jwks.json",
		"IOT_APIGW_NATS__SERVERS":                                      "nats://nats:4222",
		"IOT_APIGW_BACKENDS__IAM__TARGET":                              "dns:///iam.iot.svc:9000",
		"IOT_APIGW_BACKENDS__COMMAND__TARGET":                          "dns:///command.iot.svc:9000",
		"IOT_APIGW_BACKENDS__COMMAND__REQUEST_TIMEOUT":                 "34s",
		"IOT_APIGW_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PRIVATE_KEY_FILE": keyFile,
		"IOT_APIGW_GATEWAY__TRUSTED_PROXIES":                           "10.0.0.0/8,192.168.0.0/16",
		"IOT_APIGW_RATELIMIT__USER__RATE":                              "20",
	}))
	require.NoError(t, err)
	iam, ok := cfg.Backend("iam")
	require.True(t, ok)
	def, _ := DefaultConfig().Backend("iam")
	assert.Equal(t, "dns:///iam.iot.svc:9000", iam.Target)
	assert.Equal(t, 1, iam.MaxAttempts, "只覆盖 target 时由 Backend 补齐其余默认值")
	assert.Equal(t, def.Timeout, iam.Timeout)
	assert.Equal(t, def.KeepaliveTime, iam.KeepaliveTime)
	command, ok := cfg.Backend("command")
	require.True(t, ok)
	assert.Equal(t, "dns:///command.iot.svc:9000", command.Target)
	assert.Equal(t, 34*time.Second, command.RequestTimeout)
	assert.Equal(t, command.RequestTimeout, cfg.MaxRequestTimeout())
	device, ok := cfg.Backend("device")
	require.True(t, ok, "默认配置含 device 后端")
	assert.Equal(t, "dns:///device:9000", device.Target)
	pki, ok := cfg.Backend("pki")
	require.True(t, ok)
	assert.Equal(t, "dns:///pki:9000", pki.Target)
	_, ok = cfg.Backend("unregistered")
	assert.False(t, ok, "未登记的后端")
	assert.Equal(t, []string{"10.0.0.0/8", "192.168.0.0/16"}, cfg.Gateway.TrustedProxies)
	assert.Equal(t, 20, cfg.RateLimit.User.Rate)
	assert.Equal(t, 100, cfg.RateLimit.User.Burst)
	assert.NotEmpty(t, cfg.PrincipalToken.Keys["apigwdev1"].PrivateKey)
}

// 本地全栈的文件位置（相对本包目录）。
const (
	envExamplePath = "../../../deploy/compose/.env.example"
	apigwYAMLPath  = "../../../configs/apigw.yaml"
	iamYAMLPath    = "../../../configs/iam.yaml"
)

// devSecretVars 是 .env.example 中注入 apigw 的固定开发值（与 DevSecretFingerprints 一一对应）。
var devSecretVars = []string{"IOT_NATS_APIGW_PASSWORD", "IOT_VALKEY_APIGW_PASSWORD"}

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
}

// composeEnviron 按 deploy/compose 中 apigw 服务的写法以 *_FILE 注入 secret：口令取自 .env.example，
// 内部令牌私钥临时生成（对应 make env 调用 iotctl jwt keypair 生成的 apigwdev1.key）。
func composeEnviron(t *testing.T) map[string]string {
	t.Helper()
	vals := readEnvExample(t)
	files := map[string]string{
		"CACHE__PASSWORD": vals["IOT_VALKEY_APIGW_PASSWORD"],
		"NATS__PASSWORD":  vals["IOT_NATS_APIGW_PASSWORD"],
		"PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PRIVATE_KEY": signingKeyPEM(t),
	}
	dir := t.TempDir()
	environ := map[string]string{}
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
	cfg, err := LoadConfig(apigwYAMLPath, conf2Environ(vars))
	require.NoError(t, err, "configs/apigw.yaml 与 compose 注入的 secret 应能通过开发环境校验")
	assert.False(t, cfg.IsProd())
	vars[EnvPrefix+"APP__ENV"] = "staging"
	_, err = LoadConfig(apigwYAMLPath, conf2Environ(vars))
	require.ErrorContains(t, err, "预发布环境密钥检查未通过")
	assert.Contains(t, err.Error(), "nats.password")
	assert.Equal(t, "http://iam:8080/.well-known/jwks.json", cfg.JWKS.URL)
	iam, ok := cfg.Backend("iam")
	require.True(t, ok)
	assert.Equal(t, "dns:///iam:9000", iam.Target)
	product, ok := cfg.Backend("product")
	require.True(t, ok)
	assert.Equal(t, "dns:///product:9000", product.Target)
	assert.Equal(t, 1, product.MaxAttempts)
	device, ok := cfg.Backend("device")
	require.True(t, ok)
	assert.Equal(t, "dns:///device:9000", device.Target)
	assert.Equal(t, 1, device.MaxAttempts)
	pki, ok := cfg.Backend("pki")
	require.True(t, ok)
	assert.Equal(t, "dns:///pki:9000", pki.Target)
	assert.Equal(t, 1, pki.MaxAttempts)
	for _, name := range []string{"connector", "processor", "data", "command", "rule", "alarm", "notify"} {
		want, _ := DefaultConfig().Backend(name)
		got, exists := cfg.Backend(name)
		require.True(t, exists)
		assert.Equal(t, want, got, name)
	}
	command, _ := cfg.Backend("command")
	assert.Equal(t, 33*time.Second, command.RequestTimeout, "只在 YAML 中指定 target 时仍补齐截止时间")
	assert.ElementsMatch(t, []string{"iam", "product", "device", "pki", "connector", "processor", "data", "command", "rule", "alarm", "notify"},
		slices.Collect(maps.Keys(cfg.Backends)),
		"configs/apigw.yaml 的 backends 与后端登记表一致")
	assert.Equal(t, "dns:///iam:9000", cfg.IAMInternal.Target)
	assert.Equal(t, time.Second, cfg.IAMInternal.Timeout, "只覆盖 target 时其余字段保持默认值")
	assert.Equal(t, Name, cfg.Cache.Username)
	assert.Equal(t, Name, cfg.NATS.User)
	assert.Equal(t, int64(32*MiB), cfg.Idempotency.GlobalBudget, "本地 512 MB 共享 Valkey 取 32 MiB（设计第 10、11 节）")
	assert.True(t, cfg.Features.APIDocs)
	assert.Zero(t, cfg.StateStore.DurableReplicas, "本地单节点 Valkey")
	assert.NotEmpty(t, cfg.PrincipalToken.Keys[cfg.PrincipalToken.Active].PrivateKey)

	// 生产环境由 conf.Load 执行同样的检查：.env.example 的开发口令全部被拒绝
	err = pkgconf.CheckSecrets(cfg, SecretPolicy())
	require.Error(t, err)
	for _, path := range []string{"cache.password", "nats.password"} {
		assert.Contains(t, err.Error(), path+": ", path)
	}
	assert.NotContains(t, err.Error(), "principal_token", "随机生成的私钥不会被拦截")
}

// TestUserTokenTTLNotBelowIAM 校验本地全栈的令牌寿命配置（设计第 17 节发布清单）：apigw 拒绝 exp − iat 超过自身
// user_token.ttl 的令牌，因此 iam 签发的寿命不得超过它。服务模块之间不能互相 import，这里只加载 configs/iam.yaml 的
// user_token 段，底值取 iam DefaultConfig 同样使用的 authn.DefaultUserTokenConfig()。
func TestUserTokenTTLNotBelowIAM(t *testing.T) {
	t.Parallel()
	apigw, err := LoadConfig(apigwYAMLPath, conf2Environ(composeEnviron(t)))
	require.NoError(t, err)
	iam := struct {
		UserToken authn.UserTokenConfig `koanf:"user_token"`
	}{UserToken: authn.DefaultUserTokenConfig()}
	require.NoError(t, pkgconf.Load(&iam, pkgconf.WithFile(iamYAMLPath)))
	assert.LessOrEqual(t, iam.UserToken.TTL, apigw.UserToken.TTL,
		"configs/iam.yaml 的 user_token.ttl 不得超过 configs/apigw.yaml 的 user_token.ttl")
	assert.Equal(t, iam.UserToken.Issuer, apigw.UserToken.Issuer)
	assert.Equal(t, iam.UserToken.Audience, apigw.UserToken.Audience)
}
