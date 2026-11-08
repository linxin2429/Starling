package egress_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/egress"
)

// TestConfigSecrets 校验出站代理 URL 的密钥标签：生产环境检查代理 URL 中内嵌的认证口令（CFG-53）。
func TestConfigSecrets(t *testing.T) {
	t.Parallel()
	sum := sha256.Sum256([]byte("proxy"))
	strong := hex.EncodeToString(sum[:])
	tests := []struct {
		name    string
		proxy   string
		wantErr string
	}{
		{name: "未配置代理"},
		{name: "代理不带认证", proxy: "http://proxy.iot-system:3128"},
		{name: "代理带强口令", proxy: "http://egress:" + strong + "@proxy.iot-system:3128"},
		{name: "代理带弱口令", proxy: "socks5://egress:password@proxy:1080", wantErr: "proxy_url: 内嵌口令使用了已知的默认值或弱口令"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := egress.DefaultConfig()
			cfg.ProxyURL = tt.proxy
			err := conf.CheckSecrets(cfg, conf.SecretPolicy{})
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
