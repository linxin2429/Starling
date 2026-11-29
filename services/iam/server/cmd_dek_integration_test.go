//go:build integration

package server

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/cache"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// dekITAuditSubject 是 dek rewrap 的平台审计 subject。
const dekITAuditSubject = "audit.iam.tenant_data_key.rewrapped"

// dekITKMS 返回 local KMS 配置：primary 为主版本，keys 为版本 → 密钥。
func dekITKMS(primary uint32, keys map[uint32][]byte) crypto.KMSConfig {
	cfg := crypto.DefaultKMSConfig()
	entries := make([]string, 0, len(keys))
	for v, k := range keys {
		entries = append(entries, crypto.FormatKeyringEntry(v, k))
	}
	cfg.Local = crypto.LocalKMSConfig{Primary: primary, Keys: strings.Join(entries, ",")}
	return cfg
}

// dekITWire 按 cfg 完成运维子命令同款的公共装配（不含平台池），用于准备与校验加密数据。
func dekITWire(t *testing.T, d *testutil.DB, cfg *conf.Config) *wireCtx {
	t.Helper()
	ctx := context.Background()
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
	w, err := newWireCtx(ctx, a, cfg, &infra{db: d.App, dbDEK: d.DEK, cache: c, kms: kms, metrics: m})
	require.NoError(t, err)
	return w
}

// dekITKEKVersions 经平台池（AsPlatform）返回各租户 DEK 的 KEK 版本（按租户、DEK 版本排序）。
func dekITKEKVersions(t *testing.T, d *testutil.DB) map[uuid.UUID][]int32 {
	t.Helper()
	var rows []struct {
		TenantID   uuid.UUID
		KEKVersion int32
	}
	err := d.Platform.InTx(db.AsPlatform(context.Background()), func(ctx context.Context) error {
		return d.Platform.Conn(ctx).Raw(
			"SELECT tenant_id, kek_version FROM tenant_data_key ORDER BY tenant_id, version").Scan(&rows).Error
	}, db.ReadOnly())
	require.NoError(t, err)
	out := map[uuid.UUID][]int32{}
	for _, r := range rows {
		out[r.TenantID] = append(out[r.TenantID], r.KEKVersion)
	}
	return out
}

// TestDEKRewrapCommand 真实执行 iam dek rewrap（设计第 6.6、8.3 节）：KEK 从 1 轮换到 2 后全部 DEK 重新包装且只用新 KEK
// 仍可解密；创建超过 1 小时的孤儿 DEK（含已是新 KEK 版本的）被删除且不被重新包装，1 小时内的孤儿保留；每次执行（含失败）
// 都在平台租户写审计；未配置 db_platform 时失败。
func TestDEKRewrapCommand(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t, pg, clock.Real())
	k1, k2, k3 := crypto.GenerateKey(), crypto.GenerateKey(), crypto.GenerateKey()
	cfg1 := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	cfg1.KMS = dekITKMS(1, map[uint32][]byte{1: k1})
	w1 := dekITWire(t, d, cfg1)

	// KEK 1 下：租户 a 有两个 DEK 版本、租户 b 一个，各存一份用户 PII；两个孤儿（租户行不存在）。
	ta, tb := d.CreateTenant(t, testutil.TenantSpec{}), d.CreateTenant(t, testutil.TenantSpec{})
	ua1, ua2, ub := idgen.New(), idgen.New(), idgen.New()
	sealA1, err := w1.sealer.Seal(ctx, ta, ua1, biz.UserPII{Email: "a1@example.com"})
	require.NoError(t, err)
	_, err = w1.envelope.RotateDEK(ctx, ta.String())
	require.NoError(t, err)
	sealA2, err := w1.sealer.Seal(ctx, ta, ua2, biz.UserPII{Phone: "+8613800000000"})
	require.NoError(t, err)
	require.NotEqual(t, sealA1.KeyVersion, sealA2.KeyVersion)
	sealB, err := w1.sealer.Seal(ctx, tb, ub, biz.UserPII{Email: "b@example.com"})
	require.NoError(t, err)
	orphanEncrypt := func(w *wireCtx, tenant uuid.UUID) {
		t.Helper()
		aad := crypto.AAD{TenantID: tenant.String(), Table: "iam_user", Column: "email", RowID: idgen.NewString()}
		_, _, err := w.envelope.Encrypt(ctx, aad, []byte("x"))
		require.NoError(t, err)
	}
	backdate := func(tenant uuid.UUID) {
		t.Helper()
		err := d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
			return d.App.Conn(ctx).Exec(
				"UPDATE tenant_data_key SET created_at = created_at - interval '2 hours' WHERE tenant_id = ?", tenant).Error
		})
		require.NoError(t, err)
	}
	oldOrphan, freshOrphan, oldOrphanV2 := idgen.New(), idgen.New(), idgen.New()
	orphanEncrypt(w1, oldOrphan)
	backdate(oldOrphan)
	orphanEncrypt(w1, freshOrphan)
	// KEK 已是最新版本的旧孤儿同样删除（不限 KEK 版本）。
	cfg2 := *cfg1
	cfg2.KMS = dekITKMS(2, map[uint32][]byte{1: k1, 2: k2})
	orphanEncrypt(dekITWire(t, d, &cfg2), oldOrphanV2)
	backdate(oldOrphanV2)

	// 未配置 db_platform：立即失败，不写审计。
	noPlatform := cfg2
	noPlatform.DBPlatform = db.Config{}
	_, err = runIAM(t, staticLoader(noPlatform), "dek", "rewrap")
	require.ErrorIs(t, err, errNoPlatformConfig)
	_, err = runIAM(t, staticLoader(cfg2), "dek", "rewrap", "--batch-size", "0")
	require.Error(t, err)
	assert.Empty(t, cmdITAudits(t, d, biz.PlatformTenantID, dekITAuditSubject))

	// 轮换到 KEK 2 后执行（每批 1 条，覆盖翻页）。
	out, err := runIAM(t, staticLoader(cfg2), "dek", "rewrap", "--batch-size", "1")
	require.NoError(t, err)
	assert.Contains(t, out, "已删除孤儿 DEK 2 个，已重新包装 DEK 4 个（KEK 版本 2）")
	assert.Equal(t, map[uuid.UUID][]int32{ta: {2, 2}, tb: {2}, freshOrphan: {2}}, dekITKEKVersions(t, d),
		"旧孤儿被删除，其余 DEK 全部为 KEK 2")

	// 只持有 KEK 2 的 KMS 仍能解密全部 PII（DEK 确已用新 KEK 包装）。
	cfgOnly2 := cfg2
	cfgOnly2.KMS = dekITKMS(2, map[uint32][]byte{2: k2})
	w2 := dekITWire(t, d, &cfgOnly2)
	pii, err := w2.sealer.Open(ctx, ta, ua1, sealA1)
	require.NoError(t, err)
	assert.Equal(t, "a1@example.com", pii.Email)
	pii, err = w2.sealer.Open(ctx, ta, ua2, sealA2)
	require.NoError(t, err)
	assert.Equal(t, "+8613800000000", pii.Phone)
	pii, err = w2.sealer.Open(ctx, tb, ub, sealB)
	require.NoError(t, err)
	assert.Equal(t, "b@example.com", pii.Email)

	// 已是最新版本时重跑：没有可做的事，仍写审计。
	out, err = runIAM(t, staticLoader(cfg2), "dek", "rewrap")
	require.NoError(t, err)
	assert.Contains(t, out, "已删除孤儿 DEK 0 个，已重新包装 DEK 0 个（KEK 版本 2）")

	// KMS 缺少旧 KEK 时重新包装失败：返回错误、输出失败结果并写失败审计，DEK 保持不变。
	cfg3 := cfg2
	cfg3.KMS = dekITKMS(3, map[uint32][]byte{3: k3})
	out, err = runIAM(t, staticLoader(cfg3), "dek", "rewrap")
	require.Error(t, err)
	assert.Contains(t, out, "DEK 维护失败（重新包装 DEK 失败）")
	assert.Equal(t, map[uuid.UUID][]int32{ta: {2, 2}, tb: {2}, freshOrphan: {2}}, dekITKEKVersions(t, d))

	audits := cmdITAudits(t, d, biz.PlatformTenantID, dekITAuditSubject)
	require.Len(t, audits, 3)
	want := []map[string]any{
		{"kek_version": 2.0, "rewrapped": 4.0, "orphans_deleted": 2.0, "failed": false},
		{"kek_version": 2.0, "rewrapped": 0.0, "orphans_deleted": 0.0, "failed": false},
		{"kek_version": 3.0, "rewrapped": 0.0, "orphans_deleted": 0.0, "failed": true, "error": "重新包装 DEK 失败"},
	}
	for i, rec := range audits {
		cmdITSystemActor(t, rec, biz.ActorCLI)
		assert.Equal(t, biz.PlatformTenantID.String(), rec.GetTenantId())
		assert.Equal(t, biz.DEKAuditResourceType, rec.GetResourceType())
		assert.Equal(t, want[i], rec.GetNewValue().AsMap())
	}
}
