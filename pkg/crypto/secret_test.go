package crypto_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
)

// strongSecret 根据种子生成测试用的强令牌，避免在仓库中出现令牌字面量。
func strongSecret(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

// TestKMSConfigSecrets 校验 KMS 配置的密钥标签：Transit 令牌与本地密钥环可为空（与 token_file / transit 二选一），
// 非空时生产环境执行密钥检查（CFG-50、CFG-53）。
func TestKMSConfigSecrets(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(c *crypto.KMSConfig)
		wantErr string
	}{
		{name: "默认配置（令牌与密钥环均为空）", mutate: func(*crypto.KMSConfig) {}},
		{name: "使用令牌文件", mutate: func(c *crypto.KMSConfig) { c.Transit.TokenFile = "/run/secrets/bao-token" }},
		{name: "强令牌", mutate: func(c *crypto.KMSConfig) { c.Transit.Token = "hvs." + strongSecret("bao") }},
		{
			name: "开发 root 令牌", mutate: func(c *crypto.KMSConfig) { c.Transit.Token = "dev-root-token" },
			wantErr: "transit.token: 疑似开发或测试环境的口令",
		},
		{
			name: "组件默认值", mutate: func(c *crypto.KMSConfig) { c.Transit.Token = "openbao" },
			wantErr: "transit.token: 使用了已知的默认值或弱口令",
		},
		{
			name: "本地密钥环过短", mutate: func(c *crypto.KMSConfig) { c.Local.Keys = "1:abcd" },
			wantErr: "local.keys: 长度不足",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := crypto.DefaultKMSConfig()
			tt.mutate(&cfg)
			err := conf.CheckSecrets(cfg, conf.SecretPolicy{})
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
