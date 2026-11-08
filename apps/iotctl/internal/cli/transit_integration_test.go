//go:build integration

package cli_test

import (
	"bytes"
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// TestTransitKEKAndCA 用真实的 OpenBao Transit（开发模式容器）走完生产路径：
// kek init（建 derived 密钥）→ ca init（私钥经 Transit 包裹的 DEK 加密）→ kek rotate → kek rewrap → ca verify。
func TestTransitKEKAndCA(t *testing.T) {
	ctx := t.Context()
	token := crypto.RandomToken(24)
	c, err := testcontainers.Run(ctx, testutil.OpenBaoImage,
		testcontainers.WithExposedPorts("8200/tcp"),
		testcontainers.WithEnv(map[string]string{"BAO_DEV_ROOT_TOKEN_ID": token, "SKIP_SETCAP": "true"}),
		testcontainers.WithCmd("server", "-dev", "-dev-listen-address=0.0.0.0:8200"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/v1/sys/health").WithPort("8200/tcp").
			WithStartupTimeout(2*time.Minute)),
	)
	testcontainers.CleanupContainer(t, c)
	require.NoError(t, err)
	addr, err := c.PortEndpoint(ctx, "8200/tcp", "http")
	require.NoError(t, err)
	enableTransit(ctx, t, addr, token)

	h := newHarness(t,
		"IOT_IOTCTL_ENV=staging",
		"IOT_IOTCTL_KMS__PROVIDER=transit",
		"IOT_IOTCTL_KMS__TRANSIT__ADDRESS="+addr,
		"IOT_IOTCTL_KMS__TRANSIT__TOKEN="+token,
		"IOT_IOTCTL_KMS__TRANSIT__KEY_NAME=iotctl-it",
	)
	h.deps.Clock = nil // 使用真实时钟：Transit 不受虚拟时间影响，证书有效期以当前时间计算
	pkiDir := filepath.Join(t.TempDir(), "pki")

	assert.Contains(t, h.mustRun("kek", "init"), "当前版本 1")
	assert.Contains(t, h.mustRun("kek", "init"), "当前版本 1", "幂等")
	h.mustRun("ca", "init", "--dir", pkiDir)
	assert.Contains(t, h.mustRun("kek", "rotate"), "当前版本 2")
	assert.Contains(t, h.mustRun("kek", "rewrap", "--pki-dir", pkiDir), "已 Rewrap 1 个数据密钥")
	assert.Contains(t, h.mustRun("kek", "rewrap", "--pki-dir", pkiDir), "已 Rewrap 0 个数据密钥")
	h.mustRun("ca", "rotate", "intermediate", "--dir", pkiDir)
	assert.Contains(t, h.mustRun("ca", "verify", "--dir", pkiDir), "与清单一致，可验证到信任库")

	// 另一把 Transit 密钥无法解密
	other := newHarness(t,
		"IOT_IOTCTL_KMS__PROVIDER=transit", "IOT_IOTCTL_KMS__TRANSIT__ADDRESS="+addr,
		"IOT_IOTCTL_KMS__TRANSIT__TOKEN="+token, "IOT_IOTCTL_KMS__TRANSIT__KEY_NAME=iotctl-other",
	)
	other.mustRun("kek", "init")
	other.mustFail("ca", "verify", "--dir", pkiDir)
}

func enableTransit(ctx context.Context, t *testing.T, addr, token string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/v1/sys/mounts/transit",
		bytes.NewBufferString(`{"type":"transit"}`))
	require.NoError(t, err)
	req.Header.Set("X-Vault-Token", token)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, 2, resp.StatusCode/100)
}
