//go:build integration

package server

import (
	"context"
	"io"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/cache"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// TestNewWireCtxWithoutGRPC 验证公共装配只依赖 db、db_dek、Valkey、KMS 与指标（运维子命令不打开 NATS、迁移连接与
// 令牌密钥集），不创建 gRPC 服务端，并提供可用的共享口令与 PII 组件。
func TestNewWireCtxWithoutGRPC(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t, pg, clock.Real())
	gw := newSigner(t, "apigw", []string{"user", "app", "service"}, authn.AudienceInternalIAM)
	cfg := testConfig(t, d.Database, map[string]signer{"gw-1": gw})

	a, err := app.New(ctx, cfg.App, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, a.Close(context.Background())) })
	m, err := data.NewMetrics(a.Metrics())
	require.NoError(t, err)
	kms, err := crypto.NewKMS(cfg.KMS, nil)
	require.NoError(t, err)
	c, err := cache.Open(cfg.Cache, cache.WithName("valkey"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })

	// 只提供运维子命令会打开的资源：nats、dbMigrate、dbPlatform 与密钥集均为空。
	in := &infra{db: d.App, dbDEK: d.DEK, cache: c, kms: kms, metrics: m}
	w, err := newWireCtx(ctx, a, cfg, in)
	require.NoError(t, err)
	assert.Nil(t, w.grpc, "公共装配不创建 gRPC 服务端")
	assert.Nil(t, w.internal)

	// 口令组件：内嵌弱口令表已加载（宽松策略下只有弱口令规则会拒绝），argon2id 哈希可校验。
	err = w.passwords.Validate(biz.PasswordPolicy{MinLength: 8, MinCharacterClasses: 1}, "", "IloveYou1")
	require.ErrorIs(t, err, biz.ErrPasswordPolicy)
	assert.Equal(t, map[string]string{"rule": biz.PasswordRuleWeak}, errorx.From(err).Metadata())
	const pw = "Correct-Horse-42"
	hash, err := w.passwords.Hasher().Hash(ctx, pw)
	require.NoError(t, err)
	ok, err := w.passwords.Hasher().Verify(ctx, pw, hash)
	require.NoError(t, err)
	assert.True(t, ok)

	// PII 组件：经 db_dek 池为租户建 DEK 后加密，并能解密回原值。
	tenantID := d.CreateTenant(t, testutil.TenantSpec{})
	userID := uuid.Must(uuid.NewV7())
	sealed, err := w.sealer.Seal(ctx, tenantID, userID, biz.UserPII{Email: "ops@example.com"})
	require.NoError(t, err)
	assert.NotZero(t, sealed.KeyVersion)
	assert.NotEmpty(t, sealed.EmailHMAC)
	pii, err := w.sealer.Open(ctx, tenantID, userID, sealed)
	require.NoError(t, err)
	assert.Equal(t, "ops@example.com", pii.Email)

	// 运维子命令以 nil 指标构造用户用例（不注册指标）。
	assert.NotNil(t, newUserUsecase(w, nil))
}
