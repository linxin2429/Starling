package mq_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/mq"
)

// strongSecret 根据种子生成测试用的强口令，避免在仓库中出现口令字面量。
func strongSecret(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

// TestConfigSecrets 校验 mq.Config 的密钥标签：凭据可为空（按部署选择认证方式），
// 非空时拒绝默认值与 deploy/compose 的开发口令（CFG-50、CFG-53）。
func TestConfigSecrets(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		password string
		token    string
		seed     string
		wantErr  string
	}{
		{name: "未配置凭据"},
		{name: "强口令", password: strongSecret("nats-password")},
		{name: "强令牌与种子", token: strongSecret("nats-token"), seed: strongSecret("nats-seed")},
		{name: "compose 开发口令", password: "dev-nats-service", wantErr: "password: 疑似开发或测试环境的口令"},
		{name: "组件默认口令", password: "nats", wantErr: "password: 使用了已知的默认值或弱口令"},
		{name: "弱令牌", token: "token", wantErr: "token: 使用了已知的默认值或弱口令"},
		{name: "过短种子", seed: "SUABC", wantErr: "nkey_seed:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := mq.DefaultConfig()
			cfg.Password, cfg.Token, cfg.NKeySeed = tt.password, tt.token, tt.seed
			err := conf.CheckSecrets(cfg, conf.SecretPolicy{})
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
