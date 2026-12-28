//go:build integration

package data_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

func TestGrantEpochsRollbackAndIsolation(t *testing.T) {
	a := newAppEnv(t)
	owner := a.newUser("grant-owner", uuid.Nil, "system:test")
	a.insert(t, owner)
	first := a.newApp("first", owner.ID, "system:test")
	second := a.newApp("second", owner.ID, "system:test")
	if first.ID.String() > second.ID.String() {
		first, second = second, first
	}
	a.insertApp(t, second, first)
	repo := data.NewVersionRepo(a.data)
	ctx := t.Context()
	_, err := repo.AdvanceEpochs(ctx, a.tenant, biz.EpochOwner, owner.ID)
	require.Error(t, err)
	foreign := a.d.CreateTenant(t, testutil.TenantSpec{})
	require.Error(t, a.tx.InTx(ctx, foreign, func(ctx context.Context) error {
		_, err := repo.AdvanceEpochs(ctx, a.tenant, biz.EpochOwner, owner.ID)
		return err
	}))
	require.Error(t, a.run(ctx, func(ctx context.Context) error {
		_, err := repo.AdvanceEpochs(ctx, a.tenant, biz.EpochTenant, a.tenant)
		return err
	}))
	rollback := errors.New("业务审计失败")
	work := func(ctx context.Context) error {
		_, err := repo.LockTenantSetting(ctx, a.tenant)
		require.NoError(t, err)
		steps, err := repo.AdvanceEpochs(ctx, a.tenant, biz.EpochOwner, owner.ID)
		require.NoError(t, err)
		assert.Equal(t, []biz.EpochStep{
			{Kind: biz.EpochUser, ID: owner.ID, After: 2},
			{Kind: biz.EpochApp, ID: first.ID, After: 2},
			{Kind: biz.EpochApp, ID: second.ID, After: 2},
		}, steps)
		steps, err = repo.AdvanceEpochs(ctx, a.tenant, biz.EpochGrant, a.tenant)
		require.NoError(t, err)
		assert.Equal(t, []biz.EpochStep{{Kind: biz.EpochGrant, ID: a.tenant, After: 2}}, steps)
		return rollback
	}
	require.ErrorIs(t, a.run(ctx, work), rollback)
	rollback = nil
	require.NoError(t, a.run(ctx, work), "上一次业务回滚时三项代次也应回滚")
	a.exec(t, "UPDATE app SET principal_epoch = ? WHERE tenant_id = ? AND id = ?", int64(math.MaxInt64), a.tenant, second.ID)
	require.Error(t, a.run(ctx, func(ctx context.Context) error {
		_, err := repo.AdvanceEpochs(ctx, a.tenant, biz.EpochOwner, owner.ID)
		return err
	}), "关联应用代次不能回绕")
	require.NoError(t, a.run(ctx, func(ctx context.Context) error {
		steps, err := repo.AdvanceEpochs(ctx, a.tenant, biz.EpochUser, owner.ID)
		require.NoError(t, err)
		assert.Equal(t, []biz.EpochStep{{Kind: biz.EpochUser, ID: owner.ID, After: 3}}, steps)
		return nil
	}))
}
