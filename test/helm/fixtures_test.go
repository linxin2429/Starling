//go:build helm

package helm_test

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/authn"
)

// serviceFile 模拟外置 ConfigMap，只写非敏感配置。刻意保留示例的 app.env=dev，
// 必须由 Deployment 的 APP__ENV 覆盖，才会触发预发布和生产环境的真实校验。
func serviceFile(t *testing.T, name string, kids map[string]string) string {
	t.Helper()
	raw, err := os.ReadFile("../../configs/" + name + ".yaml")
	require.NoError(t, err)
	var cfg map[string]map[string]any
	require.NoError(t, yaml.Unmarshal(raw, &cfg))
	principal := cfg["principal_token"]
	if name == "apigw" {
		principal["active"] = kids[name]
		cfg["state_store"] = map[string]any{"durable_replicas": 1}
		cfg["features"]["api_docs"] = false
	} else {
		cfg["kms"] = map[string]any{
			"provider": "transit",
			"transit":  map[string]string{"address": "https://openbao.security.svc:8200", "key_name": name},
		}
		// 保留各服务已有的签发方与主体类型白名单，仅替换 kid。
		policies, ok := principal["keys"].(map[string]any)
		require.True(t, ok)
		renamed := map[string]any{}
		for _, value := range policies {
			policy, ok := value.(map[string]any)
			require.True(t, ok)
			issuer, ok := policy["service"].(string)
			require.True(t, ok)
			require.NotEmpty(t, kids[issuer])
			renamed[kids[issuer]] = policy
		}
		principal["keys"] = renamed
		if name == "iam" {
			cfg["platform"]["require_login_allowlist"] = true
			cfg["jwt"]["active"] = kids["jwt"]
			cfg["refresh"]["active"] = kids["refresh"]
		} else {
			cfg["service_token"]["active"] = kids[name]
		}
	}
	if name == "device" {
		cfg["oss"]["access_key"] = "device"
	}
	delete(cfg, "db_import")
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), name+".yaml")
	require.NoError(t, os.WriteFile(file, data, 0o600))
	return file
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
