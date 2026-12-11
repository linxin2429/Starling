//go:build integration

package data_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// TestOrphanDEKs 验证孤儿 DEK 的列出与删除（设计第 6.6 节）：平台账号为 NOBYPASSRLS 时经平台策略跨租户列出；租户存在的
// DEK 与 1 小时内创建的 DEK 都不算孤儿；删除后 RewrapDEKs 不再处理它们。
func TestOrphanDEKs(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(testNow.Add(-3 * time.Hour))
	d := testutil.NewDB(t, pg, clk)
	store, err := data.NewDEKStore(d.DEK, d.Platform, clk, idgen.V7{})
	require.NoError(t, err)
	orphans := data.NewOrphanDEKStore(d.DEK, d.Platform)
	k1, k2 := crypto.GenerateKey(), crypto.GenerateKey()
	kr1, err := crypto.NewKeyring(1, map[uint32][]byte{1: k1})
	require.NoError(t, err)
	env1, err := crypto.NewEnvelope(crypto.NewLocalKMS(kr1), store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	encrypt := func(tenant uuid.UUID) {
		t.Helper()
		aad := crypto.AAD{TenantID: tenant.String(), Table: "iam_user", Column: "email", RowID: idgen.NewString()}
		_, _, err := env1.Encrypt(ctx, aad, []byte("x"))
		require.NoError(t, err)
	}

	// 3 小时前：两个孤儿租户（orphanA 有两个版本）与一个存在的租户。
	orphanA, orphanB := idgen.New(), idgen.New()
	live := d.CreateTenant(t, testutil.TenantSpec{})
	encrypt(orphanA)
	_, err = env1.RotateDEK(ctx, orphanA.String())
	require.NoError(t, err)
	encrypt(orphanB)
	encrypt(live)
	// 30 分钟前：新建的孤儿（可能是仍在建的租户），不得删除。
	clk.Set(testNow.Add(-30 * time.Minute))
	fresh := idgen.New()
	encrypt(fresh)
	clk.Set(testNow)
	before := testNow.Add(-time.Hour)

	want := []uuid.UUID{orphanA, orphanB}
	slices.SortFunc(want, func(a, b uuid.UUID) int { return slices.Compare(a[:], b[:]) })
	got, err := orphans.ListOrphanDEKTenants(ctx, before, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Equal(t, want, got, "平台池 + AsPlatform 跨租户列出；存在的租户与 1 小时内的 DEK 不算孤儿")
	page, err := orphans.ListOrphanDEKTenants(ctx, before, uuid.Nil, 1)
	require.NoError(t, err)
	assert.Equal(t, want[:1], page)
	page, err = orphans.ListOrphanDEKTenants(ctx, before, want[0], 1)
	require.NoError(t, err)
	assert.Equal(t, want[1:], page, "按租户 ID 键集翻页")
	all, err := orphans.ListOrphanDEKTenants(ctx, testNow, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Contains(t, all, fresh, "截止时间晚于创建时间时 1 小时内的孤儿也会列出（截止时间由调用方决定）")
	_, err = data.NewOrphanDEKStore(d.DEK, nil).ListOrphanDEKTenants(ctx, before, uuid.Nil, 10)
	require.Error(t, err, "未配置平台池")

	n, err := orphans.DeleteOrphanDEKs(ctx, live, testNow)
	require.NoError(t, err)
	assert.Zero(t, n, "租户行存在时不删除")
	n, err = orphans.DeleteOrphanDEKs(ctx, fresh, before)
	require.NoError(t, err)
	assert.Zero(t, n, "删除条件同样带截止时间")
	n, err = orphans.DeleteOrphanDEKs(ctx, orphanA, before)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	n, err = orphans.DeleteOrphanDEKs(ctx, orphanB, before)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	_, err = store.Current(ctx, orphanA.String())
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)
	got, err = orphans.ListOrphanDEKTenants(ctx, before, uuid.Nil, 10)
	require.NoError(t, err)
	assert.Empty(t, got)

	// KEK 轮换到 2 后重新包装：只处理剩下的 live 与 fresh，被删除的孤儿不再出现。
	kr2, err := crypto.NewKeyring(2, map[uint32][]byte{1: k1, 2: k2})
	require.NoError(t, err)
	env2, err := crypto.NewEnvelope(crypto.NewLocalKMS(kr2), store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	rewrapped, err := env2.RewrapDEKs(ctx, 10)
	require.NoError(t, err)
	assert.Equal(t, 2, rewrapped)
	for _, tenant := range []uuid.UUID{live, fresh} {
		cur, err := store.Current(ctx, tenant.String())
		require.NoError(t, err)
		assert.Equal(t, uint32(2), cur.KEKVersion)
	}
	stale, err := store.ListStale(ctx, 2, 10)
	require.NoError(t, err)
	assert.Empty(t, stale)
}
