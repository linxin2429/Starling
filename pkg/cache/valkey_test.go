package cache

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(c *Config)
		wantErr string
	}{
		{name: "default ok", mutate: func(*Config) {}},
		{name: "empty mode means standalone", mutate: func(c *Config) { c.Mode = "" }},
		{name: "standalone two addrs", mutate: func(c *Config) { c.Addrs = []string{"a:1", "b:2"} }, wantErr: "恰好 1 个"},
		{name: "no addrs", mutate: func(c *Config) { c.Mode, c.Addrs = ModeCluster, nil }, wantErr: "cache.addrs 不能为空"},
		{name: "bad addr", mutate: func(c *Config) { c.Addrs = []string{"localhost"} }, wantErr: "地址非法"},
		{name: "cluster db", mutate: func(c *Config) { c.Mode, c.DB = ModeCluster, 1 }, wantErr: "cluster 模式下只能为 0"},
		{name: "cluster ok", mutate: func(c *Config) { c.Mode, c.Addrs = ModeCluster, []string{"a:1", "b:2"} }},
		{name: "sentinel no master", mutate: func(c *Config) { c.Mode = ModeSentinel }, wantErr: "master_name"},
		{name: "sentinel ok", mutate: func(c *Config) { c.Mode, c.MasterName = ModeSentinel, "mymaster" }},
		{name: "bad mode", mutate: func(c *Config) { c.Mode = "ring" }, wantErr: "cache.mode 取值非法"},
		{name: "negative db", mutate: func(c *Config) { c.DB = -1 }, wantErr: "cache.db 不能为负"},
		{name: "negative pool", mutate: func(c *Config) { c.PoolSize = -1 }, wantErr: "连接池参数不能为负"},
		{name: "negative timeout", mutate: func(c *Config) { c.ReadTimeout = -time.Second }, wantErr: "超时参数不能为负"},
		{name: "bad retries", mutate: func(c *Config) { c.MaxRetries = -2 }, wantErr: "max_retries"},
		{name: "cert without key", mutate: func(c *Config) { c.TLS.CertPath = "c.pem" }, wantErr: "必须同时配置"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := DefaultConfig("device")
			tt.mutate(&c)
			err := c.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestUniversalOptions(t *testing.T) {
	t.Parallel()
	c := DefaultConfig("device")
	c.Username, c.Password = "device", "pw"
	o, err := c.universalOptions()
	require.NoError(t, err)
	assert.False(t, o.IsClusterMode)
	assert.Empty(t, o.MasterName)
	assert.Equal(t, "device", o.ClientName)
	assert.Equal(t, "pw", o.Password)
	assert.Nil(t, o.TLSConfig)

	c.Mode = ModeCluster
	o, err = c.universalOptions()
	require.NoError(t, err)
	assert.True(t, o.IsClusterMode)

	c.Mode, c.MasterName, c.SentinelPassword = ModeSentinel, "mymaster", "spw"
	o, err = c.universalOptions()
	require.NoError(t, err)
	assert.Equal(t, "mymaster", o.MasterName)
	assert.Equal(t, "spw", o.SentinelPassword)

	_, err = Config{}.universalOptions()
	require.ErrorContains(t, err, "cache: 配置非法")
}

// 连接全部被占用时，等待方须在操作时限之前放弃，且不影响已有连接。
func TestContextTimeoutPoolWait(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)
	cfg := DefaultConfig("device")
	cfg.Addrs, cfg.PoolSize, cfg.MaxRetries, cfg.ReadTimeout = []string{srv.Addr()}, 1, -1, time.Second
	c, err := Open(cfg, WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })
	ctx := t.Context()
	require.NoError(t, c.Ping(ctx).Err())
	conns := srv.TotalConnectionCount()

	// WATCH 在回调期间独占池中唯一的连接。
	err = c.Watch(ctx, func(*redis.Tx) error {
		short, cancel := context.WithTimeout(ctx, cfg.ReadTimeout)
		defer cancel()
		require.ErrorIs(t, c.Get(short, "k").Err(), redis.ErrPoolTimeout)
		require.NoError(t, short.Err())
		return nil
	}, "k")
	require.NoError(t, err)
	require.NoError(t, c.Ping(ctx).Err())
	assert.Equal(t, conns, srv.TotalConnectionCount())
}

// writeTestCert 生成自签名证书与私钥文件（仅测试用，每次运行随机生成，不入库）。
func writeTestCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "valkey-test"},
		NotBefore:             time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:              time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	dir := t.TempDir()
	certPath, keyPath = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath
}

func TestTLSConfig(t *testing.T) {
	t.Parallel()
	certPath, keyPath := writeTestCert(t)
	cfg, err := TLSConfig{Enabled: true, CAPath: certPath, CertPath: certPath, KeyPath: keyPath, ServerName: "valkey"}.tlsConfig()
	require.NoError(t, err)
	assert.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
	assert.Equal(t, "valkey", cfg.ServerName)
	assert.NotNil(t, cfg.RootCAs)
	assert.Len(t, cfg.Certificates, 1)

	cfg, err = TLSConfig{}.tlsConfig()
	require.NoError(t, err)
	assert.Nil(t, cfg)

	_, err = TLSConfig{Enabled: true, CAPath: filepath.Join(t.TempDir(), "missing.pem")}.tlsConfig()
	require.ErrorContains(t, err, "读取 CA 文件")
	_, err = TLSConfig{Enabled: true, CAPath: keyPath}.tlsConfig()
	require.ErrorContains(t, err, "没有合法证书")
	_, err = TLSConfig{Enabled: true, CertPath: certPath, KeyPath: certPath}.tlsConfig()
	require.ErrorContains(t, err, "加载客户端证书")

	c := DefaultConfig("device")
	c.TLS = TLSConfig{Enabled: true, CAPath: keyPath}
	_, err = Open(c)
	require.ErrorContains(t, err, "没有合法证书")
}

// Open 不主动建连，可以在单元测试中验证装配、指标注册与名称。
func TestOpen(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	c, err := Open(DefaultConfig("device"), WithRegisterer(reg), WithTracerProvider(noop.NewTracerProvider()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	assert.Equal(t, "valkey", c.Name())
	assert.Equal(t, "valkey:valkey", c.Checker().Name())
	n, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	assert.Equal(t, 10, n)

	_, err = Open(DefaultConfig("device"), WithRegisterer(reg))
	require.ErrorContains(t, err, "WithName")

	cluster := DefaultConfig("device")
	cluster.Mode, cluster.Addrs = ModeCluster, []string{"127.0.0.1:7000", "127.0.0.1:7001"}
	cc, err := Open(cluster, WithName("cluster"), WithRegisterer(reg))
	require.NoError(t, err)
	require.NoError(t, cc.Close())

	_, err = Open(Config{})
	require.Error(t, err)
}

func TestPoolCollector(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(newPoolCollector("p", func() *redis.PoolStats {
		return &redis.PoolStats{Hits: 5, TotalConns: 3, WaitDurationNs: int64(2 * time.Second)}
	})))
	err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP iot_cache_pool_hits_total 从连接池取到空闲连接的累计次数。
# TYPE iot_cache_pool_hits_total counter
iot_cache_pool_hits_total{pool="p"} 5
# HELP iot_cache_pool_total_conns 连接池当前连接总数。
# TYPE iot_cache_pool_total_conns gauge
iot_cache_pool_total_conns{pool="p"} 3
# HELP iot_cache_pool_wait_duration_seconds_total 等待连接的累计耗时。
# TYPE iot_cache_pool_wait_duration_seconds_total counter
iot_cache_pool_wait_duration_seconds_total{pool="p"} 2
`), "iot_cache_pool_hits_total", "iot_cache_pool_total_conns", "iot_cache_pool_wait_duration_seconds_total")
	require.NoError(t, err)

	nilReg := prometheus.NewRegistry()
	require.NoError(t, nilReg.Register(newPoolCollector("n", func() *redis.PoolStats { return nil })))
	n, err := testutil.GatherAndCount(nilReg)
	require.NoError(t, err)
	assert.Equal(t, 10, n)
}

type netTimeout struct{}

func (netTimeout) Error() string   { return "i/o timeout" }
func (netTimeout) Timeout() bool   { return true }
func (netTimeout) Temporary() bool { return true }

func TestMapError(t *testing.T) {
	sentinel := errorx.NotFound("SESSION_NOT_FOUND", "会话不存在")
	tests := []struct {
		name     string
		err      error
		wantCode errorx.Code
	}{
		{"nil value", redis.Nil, errorx.CodeNotFound},
		{"wrapped nil", fmt.Errorf("get: %w", redis.Nil), errorx.CodeNotFound},
		{"errorx passthrough", sentinel, errorx.CodeNotFound},
		{"canceled", context.Canceled, errorx.CodeCanceled},
		{"deadline", context.DeadlineExceeded, errorx.CodeDeadlineExceeded},
		{"net timeout", &net.OpError{Op: "read", Err: netTimeout{}}, errorx.CodeDeadlineExceeded},
		{"net refused", &net.OpError{Op: "dial", Err: errors.New("refused")}, errorx.CodeUnavailable},
		{"closed", redis.ErrClosed, errorx.CodeUnavailable},
		{"pool timeout", redis.ErrPoolTimeout, errorx.CodeUnavailable},
		{"other", errors.New("WRONGTYPE"), errorx.CodeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := MapError(tt.err)
			assert.Equal(t, tt.wantCode, errorx.CodeOf(got))
			assert.ErrorIs(t, got, tt.err)
		})
	}
	assert.NoError(t, MapError(nil))
	assert.True(t, IsNil(fmt.Errorf("x: %w", redis.Nil)))
	assert.False(t, IsNil(errors.New("x")))
}

func TestWithContextTimeout(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		mode string
		opts []Option
		want bool
	}{
		{"未启用", ModeStandalone, nil, false},
		{"单节点", ModeStandalone, []Option{WithContextTimeout()}, true},
		{"集群", ModeCluster, []Option{WithContextTimeout()}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig("processor")
			cfg.Mode = tt.mode
			client, err := Open(cfg, tt.opts...)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, client.Close()) })
			switch c := client.UniversalClient.(type) {
			case *redis.Client:
				assert.Equal(t, tt.want, c.Options().ContextTimeoutEnabled)
			case *redis.ClusterClient:
				assert.Equal(t, tt.want, c.Options().ContextTimeoutEnabled)
			default:
				t.Fatalf("意外的客户端类型 %T", c)
			}
		})
	}
}
