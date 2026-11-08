//go:build integration

package authn_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// valkeyAddr 由 TestMain 在启动 Valkey 容器后设置，整个测试包复用同一个容器（TEST-26）。
var valkeyAddr string

func TestMain(m *testing.M) {
	os.Exit(runWithValkey(m))
}

func runWithValkey(m *testing.M) int {
	ctx := context.Background()
	c, err := testcontainers.Run(ctx, testutil.ValkeyImage,
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp").WithStartupTimeout(time.Minute)),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "启动 Valkey 容器失败: %v\n", err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(c) }()
	if valkeyAddr, err = c.PortEndpoint(ctx, "6379/tcp", ""); err != nil {
		fmt.Fprintf(os.Stderr, "获取 Valkey 地址失败: %v\n", err)
		return 1
	}
	return m.Run()
}

// newValkeyStore 为每个测试使用独立的 key 前缀（TEST-26）。
func newValkeyStore(t *testing.T) (*authn.ValkeyNonceStore, redis.UniversalClient, string) {
	t.Helper()
	client := redis.NewUniversalClient(&redis.UniversalOptions{Addrs: []string{valkeyAddr}})
	t.Cleanup(func() { _ = client.Close() })
	prefix := "test:" + strings.ReplaceAll(t.Name(), "/", "_") + ":" + crypto.RandomToken(6) + ":"
	store, err := authn.NewValkeyNonceStore(client, prefix)
	require.NoError(t, err)
	return store, client, prefix
}

func TestValkeyNonceStoreIntegration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, client, prefix := newValkeyStore(t)

	ok, err := store.Claim(ctx, "ak:n1", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)
	ok, err = store.Claim(ctx, "ak:n1", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok, "重放")

	ttl, err := client.PTTL(ctx, prefix+"ak:n1").Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, 50*time.Second, "键带过期时间")

	ok, err = store.Claim(ctx, "ak:short", 100*time.Millisecond)
	require.NoError(t, err)
	assert.True(t, ok)
	require.Eventually(t, func() bool {
		ok, err := store.Claim(ctx, "ak:short", time.Minute)
		return err == nil && ok
	}, 5*time.Second, 50*time.Millisecond, "过期后可再次占用")

	_, err = store.Claim(ctx, "x", 0)
	require.Error(t, err)

	defaultPrefix, err := authn.NewValkeyNonceStore(client, "")
	require.NoError(t, err)
	key := "ak:" + crypto.RandomToken(8)
	ok, err = defaultPrefix.Claim(ctx, key, time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)
	n, err := client.Exists(ctx, authn.DefaultNonceKeyPrefix+key).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	require.NoError(t, client.Del(ctx, authn.DefaultNonceKeyPrefix+key).Err())
}

func TestValkeyNonceStoreUnavailable(t *testing.T) {
	t.Parallel()
	client := redis.NewUniversalClient(&redis.UniversalOptions{Addrs: []string{valkeyAddr}})
	store, err := authn.NewValkeyNonceStore(client, "test:closed:")
	require.NoError(t, err)
	require.NoError(t, client.Close())
	_, err = store.Claim(t.Context(), "k", time.Minute)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "err=%v", err)
}

type oneSecret struct{ ak, sk string }

func (s oneSecret) SecretKey(_ context.Context, ak string) ([]byte, error) {
	if ak != s.ak {
		return nil, errorx.NotFound(errorx.ReasonNotFound, "AccessKey 不存在")
	}
	return []byte(s.sk), nil
}

// TestAKSKAcrossReplicasIntegration 两个 apigw 副本共享 Valkey：同一签名请求只能被接受一次。
func TestAKSKAcrossReplicasIntegration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, _, _ := newValkeyStore(t)
	clk := clock.NewFake(time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC))
	secrets := oneSecret{ak: "AKREPLICA1", sk: "sk-replica"}
	v1, err := authn.NewAKSKVerifier(authn.DefaultAKSKConfig(), secrets, store, clk)
	require.NoError(t, err)
	v2, err := authn.NewAKSKVerifier(authn.DefaultAKSKConfig(), secrets, store, clk)
	require.NoError(t, err)
	signer, err := authn.NewAKSKSigner(secrets.ak, []byte(secrets.sk), clk)
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.iot/api/v1/devices",
		strings.NewReader(`{"name":"d1"}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	require.NoError(t, signer.Sign(req))
	replay := req.Clone(ctx)
	body, err := req.GetBody()
	require.NoError(t, err)
	replay.Body = body

	ak, err := v1.Verify(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, secrets.ak, ak)
	_, err = v2.Verify(ctx, replay)
	require.ErrorIs(t, err, authn.ErrNonceReplayed, "另一副本拒绝重放")
}
