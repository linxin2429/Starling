package cache_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/cache"
	"github.com/dengxinlin/iot-platform/pkg/conf"
)

// strongSecret 根据种子生成测试用的强口令，避免在仓库中出现口令字面量。
func strongSecret(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

// TestConfigSecrets 校验 cache.Config 的密钥标签：生产环境 ACL 口令必填，拒绝 deploy/compose 的开发口令（CFG-50、CFG-53）。
func TestConfigSecrets(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		password string
		sentinel string
		wantErr  string
	}{
		{name: "强口令", password: strongSecret("cache")},
		{name: "强口令与哨兵强口令", password: strongSecret("cache"), sentinel: strongSecret("sentinel")},
		{name: "口令为空", wantErr: "password: 密钥为空"},
		{name: "compose 开发口令", password: "dev-valkey-connector", wantErr: "password: 疑似开发或测试环境的口令"},
		{name: "组件默认口令", password: "valkey", wantErr: "password: 使用了已知的默认值或弱口令"},
		{
			name: "哨兵开发口令", password: strongSecret("cache"), sentinel: "dev-valkey-default",
			wantErr: "sentinel_password: 疑似开发或测试环境的口令",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := cache.DefaultConfig("device")
			cfg.Password, cfg.SentinelPassword = tt.password, tt.sentinel
			err := conf.CheckSecrets(cfg, conf.SecretPolicy{})
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
