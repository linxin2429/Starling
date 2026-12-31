package biz_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestUpdateTenantQuotaReplacement(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	ctx := tenantOperator(t)
	cur := tenantRow()
	cur.QuotaOverrides = map[string]int64{
		quota.RulesPerTenant: 1, quota.SubscriptionsPerTenant: 3, quota.ProductsPerTenant: 17,
	}
	input := map[string]int64{quota.RulesPerTenant: 2, quota.SubscriptionsPerTenant: 3, quota.AppsPerTenant: 50}
	next := cur.Clone()
	next.Revision++
	next.QuotaOverrides = map[string]int64{quota.RulesPerTenant: 2, quota.SubscriptionsPerTenant: 3}
	e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(cur, nil)
	e.repo.EXPECT().UpdateTenant(gomock.Any(), cur.ID,
		biz.TenantPatch{QuotaOverrides: &next.QuotaOverrides}).Return(next, nil)
	req := biz.TenantUpdate{ID: cur.ID, QuotaOverrides: &input}
	view, err := e.uc.Update(ctx, req)
	require.NoError(t, err)
	require.Len(t, view.Quotas, 17)
	require.Equal(t, int64(1000), view.Quotas[quota.ProductsPerTenant])
	require.Equal(t, int64(2), view.Quotas[quota.RulesPerTenant])
	require.Len(t, input, 3, "去除与默认值相同的覆盖不可修改调用者持有的映射")
	cloned := next.Clone()
	cloned.QuotaOverrides[quota.RulesPerTenant] = 42
	require.Equal(t, int64(2), next.QuotaOverrides[quota.RulesPerTenant])
	require.Equal(t, int64(1), cur.QuotaOverrides[quota.RulesPerTenant])

	e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(next, nil)
	repeated, err := e.uc.Update(ctx, req)
	require.NoError(t, err)
	require.Equal(t, view, repeated)
	require.Equal(t, []string{"tenant.updated"}, e.eventNames())
	require.Equal(t, next.Revision, e.rec.events[0].AggregateVersion)
	require.Empty(t, e.rec.epochs)
	require.Len(t, e.rec.audits, 1)
	a := e.rec.audits[0]
	assert.Equal(t, []string{"quota_overrides"}, a.ChangedFields)
	old, updated := a.Old.(*biz.TenantView), a.New.(*biz.TenantView)
	assert.Equal(t, map[string]int64{quota.RulesPerTenant: 1, quota.ProductsPerTenant: 17}, old.Quotas)
	assert.Equal(t, map[string]int64{quota.RulesPerTenant: 2, quota.ProductsPerTenant: 1000}, updated.Quotas)
	assert.Equal(t, map[string]int64{quota.RulesPerTenant: 2}, updated.Tenant.QuotaOverrides)
	assert.Len(t, view.Tenant.QuotaOverrides, 2)
}

func TestUpdateTenantQuotaAndStorageBoundaries(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	ctx := tenantOperator(t)
	cur := tenantPlatformRow()
	for _, in := range []biz.TenantUpdate{
		{ID: cur.ID, QuotaOverrides: &map[string]int64{quota.AppsPerTenant: 1}},
		{ID: cur.ID, StorageTier: tenantPtr(biz.StorageTierD90)},
	} {
		e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(cur, nil)
		_, err := e.uc.Update(ctx, in)
		require.ErrorIs(t, err, biz.ErrPlatformTenantProtected)
	}
	cur = tenantRow()
	for _, overrides := range []map[string]int64{
		{quota.SubDevicesPerGateway: 1501}, {quota.AppsPerTenant: 0}, {"unknown": 1},
	} {
		e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(cur, nil)
		_, err := e.uc.Update(ctx, biz.TenantUpdate{ID: cur.ID, QuotaOverrides: &overrides})
		require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	}
	e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(cur, nil)
	_, err := e.uc.Update(ctx, biz.TenantUpdate{
		ID: cur.ID, QuotaOverrides: &map[string]int64{}, ExpectedRevision: cur.Revision - 1,
	})
	require.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	require.Empty(t, e.rec.events)
	require.Empty(t, e.rec.audits)
}

func TestTenantQuotaReadFailures(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	for _, ids := range [][]uuid.UUID{nil, make([]uuid.UUID, 101)} {
		_, err := e.uc.BatchGetTenantQuotas(t.Context(), ids)
		require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	}
	ids := []uuid.UUID{tenantA}
	e.repo.EXPECT().BatchQuotaInputs(gomock.Any(), ids).Return(nil, errTenantBoom)
	_, err := e.uc.BatchGetTenantQuotas(t.Context(), ids)
	require.ErrorIs(t, err, errTenantBoom)
	e.repo.EXPECT().BatchQuotaInputs(gomock.Any(), ids).Return([]biz.TenantQuotaInput{
		{ID: tenantA, PlanCode: "missing"},
	}, nil)
	_, err = e.uc.BatchGetTenantQuotas(t.Context(), ids)
	require.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(err))
}
