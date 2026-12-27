//go:build helm

package helm_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/services/iam/conf"
)

// migrationFile 模拟独立访问层提供的最小配置，不能依赖常驻服务配置中的其他字段。
func migrationFile(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile("../../configs/" + name + ".yaml")
	require.NoError(t, err)
	var source object
	require.NoError(t, yaml.Unmarshal(raw, &source))
	cfg := object{"app": source["app"], "migrate": source["migrate"]}
	clusterEndpoints(t, cfg)
	delete(cfg["app"].(object), "telemetry")
	switch name {
	case "iam":
		defaults := conf.DefaultConfig()
		cfg["audit"] = object{"retention": defaults.Audit.Retention.String()}
		cfg["login_log"] = object{"retention": defaults.LoginLog.Retention.String()}
	case "command":
		cfg["retention"] = source["retention"]
	}
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), name+".yaml")
	require.NoError(t, os.WriteFile(file, data, 0o600))
	return file
}

// serviceFile 模拟外置 ConfigMap，只写非敏感配置。刻意保留示例的 app.env=dev，
// 必须由 Deployment 的 APP__ENV 覆盖，才会触发预发布和生产环境的真实校验。
func serviceFile(t *testing.T, workload string, kids map[string]string) string {
	t.Helper()
	name := serviceName(workload)
	raw, err := os.ReadFile("../../configs/" + name + ".yaml")
	require.NoError(t, err)
	var cfg object
	require.NoError(t, yaml.Unmarshal(raw, &cfg))
	if workload == "data-writer" {
		delete(cfg, "principal_token")
		delete(cfg, "db_platform")
		delete(cfg, "device")
	}
	clusterEndpoints(t, cfg)
	if principal, ok := cfg["principal_token"].(object); ok && name != "apigw" {
		// 保留各服务已有的签发方与主体类型白名单，仅替换 kid。
		renamed := object{}
		for _, policy := range principal["keys"].(object) {
			issuer := field(t, policy, "service").(string)
			require.NotEmpty(t, kids[issuer])
			renamed[kids[issuer]] = policy
		}
		principal["keys"] = renamed
	}
	if token, ok := cfg["service_token"].(object); ok {
		require.NotEmpty(t, kids[name])
		token["active"] = kids[name]
	}
	// 服务内示例使用 Compose 地址。集群中由同一份 Chart 为三个调用方提供池路由。
	if script, ok := cfg["script"].(object); ok {
		delete(script, "pools")
		delete(script, "dedicated")
		delete(script, "draining_pools")
	}
	switch name {
	case "iam", "product", "device", "pki":
		cfg["kms"] = object{
			"provider": "transit",
			"transit":  map[string]string{"address": "https://openbao.security.svc:8200", "key_name": name},
		}
	}
	switch name {
	case "apigw":
		cfg["principal_token"].(object)["active"] = kids[name]
		cfg["state_store"] = object{"durable_replicas": 1}
		cfg["features"].(object)["api_docs"] = false
	case "iam":
		cfg["platform"].(object)["require_login_allowlist"] = true
		cfg["jwt"].(object)["active"] = kids["jwt"]
		cfg["refresh"].(object)["active"] = kids["refresh"]
	case "device":
		cfg["oss"].(object)["access_key"] = "device"
		cfg["oss"].(object)["endpoint"] = "https://seaweedfs-s3.storage.svc:8333"
		cfg["oss"].(object)["public_endpoint"] = "https://downloads.example"
	case "push":
		cfg["http_edge"].(object)["cors"] = object{"allowed_origins": []string{"https://console.example"}}
	case "connector":
		account, err := nkeys.CreateAccount()
		require.NoError(t, err)
		pub, err := account.PublicKey()
		require.NoError(t, err)
		account.Wipe()
		cfg["nats_signing"] = object{"account": pub}
	}
	delete(cfg, "db_import")
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), name+".yaml")
	require.NoError(t, os.WriteFile(file, data, 0o600))
	return file
}

// clusterEndpoints 将 Compose 短名替换为与默认 NetworkPolicy 一致的集群端点。
// 业务连接走 PgBouncer，只有分区维护与迁移走主库。
func clusterEndpoints(t *testing.T, cfg object) {
	t.Helper()
	field(t, cfg, "app.telemetry").(object)["endpoint"] = "otel-collector.monitoring.svc:4317"
	if nats, ok := cfg["nats"].(object); ok {
		nats["servers"] = []string{"nats://nats.messaging.svc:4222"}
	}
	if cache, ok := cfg["cache"].(object); ok && cache["addrs"] != nil {
		cache["addrs"] = []string{"valkey.databases.svc:6379"}
	}
	for _, key := range []string{"db", "db_platform", "db_dek", "migrate"} {
		section, ok := cfg[key].(object)
		if !ok {
			continue
		}
		host := "pgbouncer.databases.svc:6432"
		if key == "migrate" {
			host = "postgres.databases.svc:5432"
		}
		dsn := strings.Replace(section["dsn"].(string), "@postgres:5432/", "@"+host+"/", 1)
		require.Contains(t, dsn, "@"+host+"/")
		section["dsn"] = strings.Replace(dsn, "sslmode=disable", "sslmode=verify-full", 1)
	}
}

// mqttFiles 为 connector 两个独立挂载点创建测试 CA、服务端证书和黑名单。
func mqttFiles(t *testing.T) map[string][]byte {
	t.Helper()
	authority, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "MQTT Test CA"},
		NotBefore: start, NotAfter: start.AddDate(10, 0, 0), BasicConstraintsValid: true,
		IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, &authority.PublicKey, authority)
	require.NoError(t, err)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	private, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	tls := &x509.Certificate{
		SerialNumber: big.NewInt(2), DNSNames: []string{"mqtt.example"},
		NotBefore: start, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	cert, err := x509.CreateCertificate(rand.Reader, tls, ca, &key.PublicKey, authority)
	require.NoError(t, err)
	return map[string][]byte{
		"ca.crt":         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root}),
		"tls.crt":        pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
		"tls.key":        pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}),
		"blocklist.yaml": []byte("cidrs: [192.0.2.0/24]\n"),
	}
}

// signingKeys 让同一签发方的所有验签服务拿到与其私钥匹配的公钥，材料仅存在于本次测试。
func signingKeys(t *testing.T, kids map[string]string) map[string]string {
	t.Helper()
	keys := map[string]string{}
	for role, kid := range kids {
		if role == "refresh" {
			// 同一版本在预发布和切换签发方后仍须使用相同的 MAC 密钥。
			keys[strings.ToUpper(kid)+"__KEY"] = fmt.Sprintf("%x", sha256.Sum256([]byte(rand.Text())))
			continue
		}
		signing, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		priv, err := signing.MarshalPEM()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(signing.Public().Key)
		require.NoError(t, err)
		keys[strings.ToUpper(kid)+"__PRIVATE_KEY"] = string(priv)
		keys[strings.ToUpper(kid)+"__PUBLIC_KEY"] = string(pub)
	}
	return keys
}

func credential(t *testing.T, keys map[string]string, property string) string {
	t.Helper()
	if property == "NATS_SIGNING__SEED" {
		signing, err := nkeys.CreateAccount()
		require.NoError(t, err)
		seed, err := signing.Seed()
		require.NoError(t, err)
		defer signing.Wipe()
		return string(seed)
	}
	if strings.HasSuffix(property, "__PRIVATE_KEY") || strings.HasSuffix(property, "__PUBLIC_KEY") ||
		strings.HasPrefix(property, "REFRESH__KEYS__") {
		_, key, ok := strings.Cut(property, "__KEYS__")
		require.True(t, ok)
		value, found := keys[key]
		require.True(t, found, "未登记令牌凭据 %q", property)
		return value
	}
	// 64 位十六进制值可作为独立口令与 HMAC 密钥，也满足初始开发指纹清单的格式。
	return fmt.Sprintf("%x", sha256.Sum256([]byte(rand.Text())))
}
