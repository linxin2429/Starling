//go:build integration

package crypto_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// baoAddr 与 baoToken 由 TestMain 在启动 OpenBao 开发容器后设置，整个测试包复用同一个容器（TEST-26）。
var (
	baoAddr  string
	baoToken string
)

func TestMain(m *testing.M) {
	os.Exit(runWithOpenBao(m))
}

func runWithOpenBao(m *testing.M) int {
	ctx := context.Background()
	baoToken = crypto.RandomToken(24)
	c, err := testcontainers.Run(ctx, testutil.OpenBaoImage,
		testcontainers.WithExposedPorts("8200/tcp"),
		testcontainers.WithEnv(map[string]string{"BAO_DEV_ROOT_TOKEN_ID": baoToken, "SKIP_SETCAP": "true"}),
		testcontainers.WithCmd("server", "-dev", "-dev-listen-address=0.0.0.0:8200"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/v1/sys/health").WithPort("8200/tcp").
			WithStartupTimeout(2*time.Minute)),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "启动 OpenBao 容器失败: %v\n", err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(c) }()
	if baoAddr, err = c.PortEndpoint(ctx, "8200/tcp", "http"); err != nil {
		fmt.Fprintf(os.Stderr, "获取 OpenBao 地址失败: %v\n", err)
		return 1
	}
	if err := baoRequest(ctx, http.MethodPost, "/v1/sys/mounts/transit", `{"type":"transit"}`); err != nil {
		fmt.Fprintf(os.Stderr, "启用 Transit 引擎失败: %v\n", err)
		return 1
	}
	return m.Run()
}

func baoRequest(ctx context.Context, method, path, body string) error {
	req, err := http.NewRequestWithContext(ctx, method, baoAddr+path, bytes.NewBufferString(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-Vault-Token", baoToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s 返回 %d", method, path, resp.StatusCode)
	}
	return nil
}

// newTransit 为每个测试创建独立的 KEK（独立命名空间）。
func newTransit(t *testing.T) *crypto.TransitKMS {
	t.Helper()
	cfg := crypto.DefaultTransitConfig()
	cfg.Address, cfg.Token = baoAddr, baoToken
	cfg.KeyName = "kek-" + hex.EncodeToString(crypto.RandomBytes(6))
	kms, err := crypto.NewTransitKMS(cfg, nil)
	require.NoError(t, err)
	require.NoError(t, kms.EnsureKey(t.Context()))
	return kms
}

func TestTransitKMSIntegration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	kms := newTransit(t)
	require.NoError(t, kms.EnsureKey(ctx), "幂等")

	aad := []byte("tenant-1|1")
	pt, wrapped, err := kms.GenerateDataKey(ctx, aad)
	require.NoError(t, err)
	assert.Len(t, pt, crypto.KeySize)
	v, err := kms.WrappedVersion(wrapped)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)

	got, err := kms.Unwrap(ctx, wrapped, aad)
	require.NoError(t, err)
	assert.Equal(t, pt, got)
	_, err = kms.Unwrap(ctx, wrapped, []byte("tenant-2|1"))
	require.ErrorIs(t, err, crypto.ErrDecrypt, "context 不同无法解密")

	w2, err := kms.Wrap(ctx, bytes.Repeat([]byte{7}, crypto.KeySize), aad)
	require.NoError(t, err)
	got, err = kms.Unwrap(ctx, w2, aad)
	require.NoError(t, err)
	assert.Equal(t, bytes.Repeat([]byte{7}, crypto.KeySize), got)

	require.NoError(t, kms.Rotate(ctx))
	cur, err := kms.CurrentVersion(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), cur)
	rw, err := kms.Rewrap(ctx, wrapped, aad)
	require.NoError(t, err)
	v, err = kms.WrappedVersion(rw)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)
	got, err = kms.Unwrap(ctx, rw, aad)
	require.NoError(t, err)
	assert.Equal(t, pt, got)
	_, err = kms.Rewrap(ctx, wrapped, []byte("tenant-2|1"))
	require.ErrorIs(t, err, crypto.ErrDecrypt)
}

func TestTransitEnvelopeIntegration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	kms := newTransit(t)
	store := crypto.NewMemoryDEKStore()
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	env, err := crypto.NewEnvelope(kms, store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)

	cts := map[string][]byte{}
	for _, tenant := range []string{"t1", "t2"} {
		aad := crypto.AAD{TenantID: tenant, Table: "devices", Column: "secret", RowID: "r1"}
		ct, ver, err := env.Encrypt(ctx, aad, []byte("secret-"+tenant))
		require.NoError(t, err)
		assert.Equal(t, uint32(1), ver)
		cts[tenant] = ct
	}

	// KEK 轮换后批量 Rewrap，新实例（空缓存）仍能解密
	require.NoError(t, kms.Rotate(ctx))
	n, err := env.RewrapDEKs(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	stale, err := store.ListStale(ctx, 2, 0)
	require.NoError(t, err)
	assert.Empty(t, stale)

	fresh, err := crypto.NewEnvelope(kms, store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	for tenant, ct := range cts {
		aad := crypto.AAD{TenantID: tenant, Table: "devices", Column: "secret", RowID: "r1"}
		pt, err := fresh.Decrypt(ctx, aad, ct)
		require.NoError(t, err)
		assert.Equal(t, []byte("secret-"+tenant), pt)
	}
	// 跨租户挪用密文失败
	_, err = fresh.Decrypt(ctx, crypto.AAD{TenantID: "t2", Table: "devices", Column: "secret", RowID: "r1"}, cts["t1"])
	require.ErrorIs(t, err, crypto.ErrDecrypt)
}

func TestTransitIntegrationErrors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// 非 derived 的已有密钥：EnsureKey 拒绝
	name := "legacy-" + hex.EncodeToString(crypto.RandomBytes(6))
	require.NoError(t, baoRequest(ctx, http.MethodPost, "/v1/transit/keys/"+name, `{"type":"aes256-gcm96"}`))
	cfg := crypto.DefaultTransitConfig()
	cfg.Address, cfg.Token, cfg.KeyName = baoAddr, baoToken, name
	legacy, err := crypto.NewTransitKMS(cfg, nil)
	require.NoError(t, err)
	require.Error(t, legacy.EnsureKey(ctx))

	// 令牌错误
	cfg.Token = "invalid-token"
	bad, err := crypto.NewTransitKMS(cfg, nil)
	require.NoError(t, err)
	_, err = bad.CurrentVersion(ctx)
	require.Error(t, err)

	// 密钥不存在
	cfg.Token, cfg.KeyName = baoToken, "missing-"+hex.EncodeToString(crypto.RandomBytes(6))
	missing, err := crypto.NewTransitKMS(cfg, nil)
	require.NoError(t, err)
	_, err = missing.CurrentVersion(ctx)
	require.ErrorIs(t, err, crypto.ErrTransitKeyNotFound)
}
