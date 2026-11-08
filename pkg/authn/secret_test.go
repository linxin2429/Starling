package authn_test

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/conf"
)

// TestKeySetConfigSecrets 校验签名私钥的密钥标签：只验签的公钥配置不受影响；
// 开发私钥可通过 SecretPolicy.DenySHA256 按指纹拦截（CFG-50、CFG-53）。
func TestKeySetConfigSecrets(t *testing.T) {
	t.Parallel()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	privPEM, err := key.MarshalPEM()
	require.NoError(t, err)
	pubPEM, err := authn.MarshalPublicKeyPEM(key.Public().Key)
	require.NoError(t, err)
	sum := sha256.Sum256(privPEM)
	devKeyPolicy := conf.SecretPolicy{DenySHA256: []string{hex.EncodeToString(sum[:])}}
	placeholder := strings.Join([]string{"REPLACE", "ME", "with", "pkcs8", "pem"}, "-") // 部署模板中未替换的占位值

	tests := []struct {
		name    string
		keys    []authn.KeyConfig
		policy  conf.SecretPolicy
		wantErr string
	}{
		{name: "签发方私钥", keys: []authn.KeyConfig{{ID: "k1", PrivateKey: string(privPEM)}}},
		{name: "只验签的公钥", keys: []authn.KeyConfig{{ID: "k1", PublicKey: string(pubPEM)}}},
		{
			name: "开发私钥按指纹拦截", keys: []authn.KeyConfig{{ID: "k0", PublicKey: string(pubPEM)}, {ID: "k1", PrivateKey: string(privPEM)}},
			policy: devKeyPolicy, wantErr: "keys.1.private_key: 命中禁止使用的密钥指纹",
		},
		{
			name: "占位私钥", keys: []authn.KeyConfig{{ID: "k1", PrivateKey: placeholder}},
			wantErr: "keys.0.private_key: 包含占位符标记",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := conf.CheckSecrets(authn.KeySetConfig{Active: "k1", Keys: tt.keys}, tt.policy)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
