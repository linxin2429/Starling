package biz_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

// testCatalog 构造一个最小目录：两个普通租户模板、一个平台模板。
func testCatalog(t *testing.T, version int) *biz.Catalog {
	t.Helper()
	name := biz.I18nText{Zh: "名", En: "name"}
	c, err := biz.NewCatalog(version,
		[]biz.Menu{
			{Code: "platform", Kind: biz.MenuDirectory, Name: name, PlatformOnly: true},
			{Code: "platform-tenant", Parent: "platform", Kind: biz.MenuPage, Name: name, Permission: "iam:tenant:read"},
			{Code: "system", Kind: biz.MenuDirectory, Name: name},
			{Code: "system-user", Parent: "system", Kind: biz.MenuPage, Name: name, Permission: "iam:user:read"},
		},
		[]biz.RoleTemplate{
			{Code: "tenant_admin", Name: name, DataScope: biz.DataScopeAll, Assignable: true, Permissions: []string{"iam:user:*"}},
			{
				Code: "tenant_viewer", Name: name, DataScope: biz.DataScopeDepartmentAndBelow, Assignable: true,
				Permissions: []string{"iam:user:read"},
			},
			{Code: "platform_super_admin", Platform: true, Name: name, DataScope: biz.DataScopeAll, Permissions: []string{"*"}},
		},
		[]biz.Plan{{Code: "basic", Name: name, DefaultStorageTier: biz.StorageTierD30}},
		[]biz.Feature{{Code: "open_api", Name: name}},
	)
	require.NoError(t, err)
	return c
}

type syncEnv struct {
	tx      *fakeTx
	tenants *mock.MockTenantReader
	roles   *mock.MockBuiltinRoleRepo
	repo    *mock.MockVersionRepo
	events  *recordingEvents
	audit   *recordingAuditor
	metrics *countingMetrics
	s       *biz.CatalogSyncer
}

func newSyncEnv(t *testing.T, version int) *syncEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &syncEnv{
		tx: &fakeTx{}, tenants: mock.NewMockTenantReader(ctrl), roles: mock.NewMockBuiltinRoleRepo(ctrl),
		repo: mock.NewMockVersionRepo(ctrl), events: &recordingEvents{}, audit: &recordingAuditor{},
		metrics: newCountingMetrics(),
	}
	versions := biz.NewVersions(e.repo, mock.NewMockSessionRevokeRepo(ctrl), mock.NewMockAppOwnerRepo(ctrl), e.events,
		e.metrics)
	e.s = biz.NewCatalogSyncer(e.tx, testCatalog(t, version), e.tenants, e.roles, versions, e.audit, &seqIDs{}, e.metrics)
	return e
}

func TestSyncTenantUpdatesBuiltinRoles(t *testing.T) {
	t.Parallel()
	e := newSyncEnv(t, 2)
	ctx := t.Context()
	adminID := uuid.New()
	e.repo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA, CatalogVersion: 1}, nil)
	e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(&biz.Tenant{ID: tenantA}, nil)
	e.roles.EXPECT().ListBuiltinRoles(gomock.Any(), tenantA).Return([]biz.BuiltinRole{
		{
			ID: adminID, Code: "tenant_admin", TemplateCode: "tenant_admin", DataScope: biz.DataScopeAll,
			Permissions: []string{"iam:user:*", "iam:role:read"},
		},
	}, nil)
	e.roles.EXPECT().UpdateBuiltinRole(gomock.Any(), tenantA, adminID, "名", "", biz.DataScopeAll).Return(nil)
	e.roles.EXPECT().ReplaceRolePermissions(gomock.Any(), tenantA, adminID, []string{"iam:user:*"}).Return(nil)
	e.roles.EXPECT().InsertBuiltinRole(gomock.Any(), tenantA, gomock.Any()).DoAndReturn(
		func(_ any, _ uuid.UUID, r biz.NewBuiltinRole) error {
			assert.Equal(t, "tenant_viewer", r.Code)
			assert.Equal(t, biz.DataScopeDepartmentAndBelow, r.DataScope)
			return nil
		})
	e.roles.EXPECT().ReplaceRolePermissions(gomock.Any(), tenantA, gomock.Any(), []string{"iam:user:read"}).Return(nil)
	e.roles.EXPECT().SetCatalogVersion(gomock.Any(), tenantA, 2).Return(nil)
	e.repo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 5}, nil)

	e.repo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochGrant, tenantA).
		DoAndReturn(epochAdvanced)
	updated, err := e.s.SyncTenant(ctx, tenantA)
	require.NoError(t, err)
	assert.True(t, updated)
	require.Len(t, e.events.events, 1)
	assert.Equal(t, biz.PermissionChanged{
		PermVersion: 5, Reason: biz.PermReasonRoleTemplateChanged,
		RoleCodes: []string{"tenant_admin", "tenant_viewer"},
	}, e.events.events[0].Payload)
	require.Len(t, e.audit.entries, 1)
	assert.Equal(t, "catalog", e.audit.entries[0].Entity)
	assert.Equal(t, "synced", e.audit.entries[0].Action)
	assert.Equal(t, "iam", e.audit.entries[0].Actor.ID)
	require.Len(t, e.audit.epochs, 1)
	assert.Equal(t, biz.SystemActor("iam"), e.audit.epochs[0].Actor)
	assert.Equal(t, []string{"grant_epoch"}, e.audit.epochs[0].ChangedFields)
	assert.Equal(t, 1, e.metrics.synced["updated"])
}

func TestSyncTenantSkipsWhenUpToDate(t *testing.T) {
	t.Parallel()
	e := newSyncEnv(t, 2)
	e.repo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA, CatalogVersion: 3}, nil)
	updated, err := e.s.SyncTenant(t.Context(), tenantA)
	require.NoError(t, err)
	assert.False(t, updated, "库中版本更大（新版本副本已同步）时不回退")
	assert.Empty(t, e.events.events)
	assert.Equal(t, 1, e.metrics.synced["skipped"])
}

func TestSyncAllContinuesOnFailure(t *testing.T) {
	t.Parallel()
	e := newSyncEnv(t, 2)
	t1, t2 := uuid.New(), uuid.New()
	e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return([]uuid.UUID{t1, t2}, nil)
	boom := errors.New("boom")
	e.repo.EXPECT().LockTenantSetting(gomock.Any(), t1).Return(nil, boom)
	e.repo.EXPECT().LockTenantSetting(gomock.Any(), t2).Return(&biz.TenantSetting{TenantID: t2, CatalogVersion: 2}, nil)
	failed, err := e.s.SyncAll(t.Context())
	assert.Equal(t, 1, failed)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, 1, e.metrics.synced["error"])
	assert.Equal(t, 1, e.metrics.synced["skipped"])

	e.tenants.EXPECT().ListTenantIDs(gomock.Any(), uuid.Nil, 500).Return(nil, boom)
	_, err = e.s.SyncAll(t.Context())
	require.ErrorIs(t, err, boom)
}

func TestApplyTemplatesPlatformAndErrors(t *testing.T) {
	t.Parallel()
	e := newSyncEnv(t, 1)
	ctx := t.Context()
	e.roles.EXPECT().ListBuiltinRoles(ctx, tenantA).Return(nil, nil)
	e.roles.EXPECT().InsertBuiltinRole(ctx, tenantA, gomock.Any()).Return(nil)
	e.roles.EXPECT().ReplaceRolePermissions(ctx, tenantA, gomock.Any(), []string{"*"}).Return(nil)
	e.roles.EXPECT().SetCatalogVersion(ctx, tenantA, 1).Return(nil)
	codes, err := e.s.ApplyTemplates(ctx, tenantA, true)
	require.NoError(t, err)
	assert.Equal(t, []string{"platform_super_admin"}, codes, "平台租户只写平台模板")

	boom := errors.New("boom")
	e.roles.EXPECT().ListBuiltinRoles(ctx, tenantA).Return(nil, boom)
	_, err = e.s.ApplyTemplates(ctx, tenantA, false)
	require.ErrorIs(t, err, boom)
	e.roles.EXPECT().ListBuiltinRoles(ctx, tenantA).Return(nil, nil)
	e.roles.EXPECT().InsertBuiltinRole(ctx, tenantA, gomock.Any()).Return(biz.ErrRoleCodeDuplicated)
	_, err = e.s.ApplyTemplates(ctx, tenantA, false)
	require.ErrorIs(t, err, biz.ErrRoleCodeDuplicated)
	e.roles.EXPECT().ListBuiltinRoles(ctx, tenantA).Return(nil, nil)
	e.roles.EXPECT().InsertBuiltinRole(ctx, tenantA, gomock.Any()).Return(nil)
	e.roles.EXPECT().ReplaceRolePermissions(ctx, tenantA, gomock.Any(), gomock.Any()).Return(boom)
	_, err = e.s.ApplyTemplates(ctx, tenantA, false)
	require.ErrorIs(t, err, boom)
	e.roles.EXPECT().ListBuiltinRoles(ctx, tenantA).Return(nil, nil)
	e.roles.EXPECT().InsertBuiltinRole(ctx, tenantA, gomock.Any()).Return(nil).Times(2)
	e.roles.EXPECT().ReplaceRolePermissions(ctx, tenantA, gomock.Any(), gomock.Any()).Return(nil).Times(2)
	e.roles.EXPECT().SetCatalogVersion(ctx, tenantA, 1).Return(boom)
	_, err = e.s.ApplyTemplates(ctx, tenantA, false)
	require.ErrorIs(t, err, boom)
}

func TestRoleResolver(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	tx := &fakeTx{}
	repo := mock.NewMockVersionRepo(ctrl)
	roles := mock.NewMockRolePermissionReader(ctrl)
	r := biz.NewRoleResolver(tx, roles, repo)
	ctx := t.Context()
	repo.EXPECT().GetTenantSetting(ctx, tenantA).Return(&biz.TenantSetting{PermVersion: 7}, nil)
	roles.EXPECT().RolePermissionsByCode(ctx, tenantA, "ops").Return([]string{"device:*:read"}, nil)
	perms, v, err := r.Resolve(ctx, tenantA, "ops")
	require.NoError(t, err)
	assert.Equal(t, []string{"device:*:read"}, perms)
	assert.Equal(t, int64(7), v)
	assert.Equal(t, 1, tx.snapshots, "权限与版本在同一只读快照中读取")

	repo.EXPECT().GetTenantSetting(ctx, tenantA).Return(&biz.TenantSetting{PermVersion: 7}, nil)
	roles.EXPECT().RolePermissionsByCode(ctx, tenantA, "ghost").Return(nil, biz.ErrRoleNotFound)
	_, _, err = r.Resolve(ctx, tenantA, "ghost")
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	repo.EXPECT().GetTenantSetting(ctx, tenantA).Return(nil, biz.ErrTenantNotFound)
	_, _, err = r.Resolve(ctx, tenantA, "ops")
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

func TestSyncTenantAuthorizationChanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		admin      []string
		viewer     biz.DataScope
		invalidate bool
	}{
		{"纯增权", []string{"iam:user:read"}, biz.DataScopeDepartmentAndBelow, false},
		{"原权限已被通配覆盖", []string{"iam:user:*", "iam:user:read"}, biz.DataScopeDepartmentAndBelow, false},
		{"通配收窄", []string{"iam:*:*"}, biz.DataScopeDepartmentAndBelow, true},
		{"数据范围改变", []string{"iam:user:*"}, biz.DataScopeAll, true},
		{"两个角色同时收窄也只失效一次", []string{"iam:*:*"}, biz.DataScopeAll, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newSyncEnv(t, 9)
			e.repo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).
				Return(&biz.TenantSetting{TenantID: tenantA, CatalogVersion: 8}, nil)
			e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(&biz.Tenant{ID: tenantA}, nil)
			e.roles.EXPECT().ListBuiltinRoles(gomock.Any(), tenantA).Return([]biz.BuiltinRole{
				{ID: idgen.New(), TemplateCode: "tenant_admin", DataScope: biz.DataScopeAll, Permissions: tc.admin},
				{ID: idgen.New(), TemplateCode: "tenant_viewer", DataScope: tc.viewer, Permissions: []string{"iam:user:read"}},
			}, nil)
			e.roles.EXPECT().UpdateBuiltinRole(gomock.Any(), tenantA, gomock.Any(), "名", "", gomock.Any()).Times(2)
			e.roles.EXPECT().ReplaceRolePermissions(gomock.Any(), tenantA, gomock.Any(), gomock.Any()).Times(2)
			e.roles.EXPECT().SetCatalogVersion(gomock.Any(), tenantA, 9)
			e.repo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).
				Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 5}, nil)
			if tc.invalidate {
				e.repo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochGrant, tenantA).
					DoAndReturn(epochAdvanced)
			}
			updated, err := e.s.SyncTenant(t.Context(), tenantA)
			require.NoError(t, err)
			assert.True(t, updated)
			assert.Len(t, e.events.events, 1)
			if tc.invalidate {
				assert.Len(t, e.audit.epochs, 1)
			} else {
				assert.Empty(t, e.audit.epochs)
			}
		})
	}
}
