package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

func newPreserveEnv(t *testing.T) (*tenantEnv, *mock.MockAppRepo) {
	t.Helper()
	e := newTenantEnv(t)
	apps := mock.NewMockAppRepo(gomock.NewController(t))
	e.uc = biz.NewTenantUsecase(biz.TenantDeps{
		Tx: e.tx, Tenants: e.reader, Repo: e.repo, Users: e.users, Apps: apps, Catalog: e.cat,
		Features: biz.NewFeatureGate(e.cat, e.reader), Events: e.rec, Auditor: e.rec,
	})
	return e, apps
}

func TestPreserveQuotasLockedMergeAndRetry(t *testing.T) {
	t.Parallel()
	e, apps := newPreserveEnv(t)
	seen := tenantRow()
	// 预查之后管理员调整套餐并写入覆盖，其中应用数恰好等于新套餐值。
	locked := seen.Clone()
	locked.PlanCode = "basic"
	locked.Revision++
	locked.QuotaOverrides = map[string]int64{
		quota.UsersPerTenant: 2, quota.AppsPerTenant: 5, quota.ActiveJobsPerTenant: 88,
	}
	stored := locked.Clone()
	stored.Revision++
	stored.QuotaOverrides = map[string]int64{
		quota.UsersPerTenant: 2, quota.AppsPerTenant: 5, quota.ActiveJobsPerTenant: 88,
		quota.DevicesPerTenant: 110000, quota.ProductsPerTenant: 1000, quota.TSLBytesPerTenant: 1 << 30,
		quota.RulesPerTenant: 5000, quota.SubscriptionsPerTenant: 100, quota.QueuedCommandsPerTenant: 2000000,
		quota.OnlineConnectionsPerTenant: 1000000, quota.UplinkMessagesPerDay: 10000000000,
	}
	e.reader.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return([]uuid.UUID{tenantA}, nil).Times(2)
	e.reader.EXPECT().GetTenant(gomock.Any(), tenantA).Return(seen, nil).Times(2)
	gomock.InOrder(
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(locked, nil),
		e.repo.EXPECT().UpdateTenant(gomock.Any(), tenantA, biz.TenantPatch{QuotaOverrides: &stored.QuotaOverrides}).
			DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ biz.TenantPatch) (*biz.Tenant, error) {
				assert.Equal(t, "system:iam-cli", biz.CreatedBy(ctx))
				return stored, nil
			}),
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(stored, nil),
	)
	scope := biz.OrgScope{All: true}
	e.users.EXPECT().CountUsers(gomock.Any(), tenantA, nil, scope).Return(int64(3), nil).Times(2)
	apps.EXPECT().CountApps(gomock.Any(), tenantA, nil, scope).Return(int64(6), nil).Times(2)
	in := biz.QuotaPreserve{Before: tenantNow, Set: map[string]int64{quota.DevicesPerTenant: 110000}}
	excess := []biz.QuotaExcess{
		{Key: quota.UsersPerTenant, Used: 3, Limit: 2},
		{Key: quota.AppsPerTenant, Used: 6, Limit: 5},
	}
	// 提交后输出失败。重跑仍须报告超额，但不可重复更新、发事件或审计。
	var reports []biz.QuotaReport
	err := e.uc.PreserveQuotas(t.Context(), in, func(r biz.QuotaReport) error {
		reports = append(reports, r)
		return errTenantBoom
	})
	require.ErrorIs(t, err, errTenantBoom)
	require.NoError(t, e.uc.PreserveQuotas(t.Context(), in, func(r biz.QuotaReport) error {
		reports = append(reports, r)
		return nil
	}))
	require.Equal(t, []biz.QuotaReport{
		{TenantID: tenantA, Added: []string{
			quota.DevicesPerTenant, quota.OnlineConnectionsPerTenant, quota.ProductsPerTenant,
			quota.QueuedCommandsPerTenant, quota.RulesPerTenant, quota.SubscriptionsPerTenant,
			quota.TSLBytesPerTenant, quota.UplinkMessagesPerDay,
		}, Excess: excess},
		{TenantID: tenantA, Excess: excess},
	}, reports)
	require.Len(t, locked.QuotaOverrides, 3, "不可改写更新前的审计值")
	require.Len(t, e.rec.events, 1)
	assert.Equal(t, stored.Revision, e.rec.events[0].AggregateVersion)
	require.Len(t, e.rec.audits, 1)
	assert.Equal(t, []string{"quota_overrides"}, e.rec.audits[0].ChangedFields)
	assert.Empty(t, e.rec.epochs)
}

func TestPreserveQuotasCutover(t *testing.T) {
	t.Parallel()
	e, apps := newPreserveEnv(t)
	rows := make([]*biz.Tenant, 2, 6)
	rows[0], rows[1] = tenantPlatformRow(), tenantRow()
	rows[1].CreatedAt = tenantNow
	for _, state := range []biz.TenantState{"deleting", "purging", "deleted", biz.TenantDisabled} {
		row := tenantRow()
		row.ID = tenantSeqID(byte(len(rows)))
		row.State = state
		rows = append(rows, row)
	}
	ids := make([]uuid.UUID, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
		e.reader.EXPECT().GetTenant(gomock.Any(), row.ID).Return(row, nil)
	}
	e.reader.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return(ids, nil)
	target := rows[len(rows)-1].ID
	all := biz.OrgScope{All: true}
	e.users.EXPECT().CountUsers(gomock.Any(), target, nil, all).Return(int64(10000), nil)
	apps.EXPECT().CountApps(gomock.Any(), target, nil, all).Return(int64(1000), nil)
	in := biz.QuotaPreserve{Before: tenantNow, DryRun: true}
	var reports []biz.QuotaReport
	require.NoError(t, e.uc.PreserveQuotas(t.Context(), in, func(r biz.QuotaReport) error {
		reports = append(reports, r)
		return nil
	}))
	require.Equal(t, []biz.QuotaReport{{TenantID: target, Added: []string{
		quota.AppsPerTenant, quota.OnlineConnectionsPerTenant, quota.QueuedCommandsPerTenant, quota.RulesPerTenant,
		quota.SubscriptionsPerTenant, quota.UplinkMessagesPerDay, quota.UsersPerTenant,
	}}}, reports)
	assert.Empty(t, e.tx.tenants)
	assert.Equal(t, len(rows), e.tx.snapshots)
	assert.Empty(t, e.rec.events)
	assert.Empty(t, e.rec.audits)
}

func TestPreserveQuotasValidation(t *testing.T) {
	t.Parallel()
	e, _ := newPreserveEnv(t)
	for _, set := range []map[string]int64{
		{quota.UsersPerTenant: 0},
		{quota.ProductsPerTenant: quota.MaxLimit + 1},
		{quota.FileStorageBytesPerTenant: 15},
		{"unknown": 1},
	} {
		err := e.uc.PreserveQuotas(t.Context(), biz.QuotaPreserve{Before: tenantNow, Set: set},
			func(biz.QuotaReport) error { return nil })
		require.ErrorContains(t, err, "--set")
	}
}
