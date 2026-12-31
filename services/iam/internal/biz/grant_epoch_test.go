package biz

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

func TestInterruptedRoleAndPermissionChanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		before, after []string
		reduced       bool
	}{
		{[]string{"device:device:read"}, []string{"device:*:read"}, false},
		{[]string{"device:device:read"}, []string{"device:device:read", "rule:rule:publish"}, false},
		{[]string{"device:*:read"}, []string{"device:device:read"}, true},
		{[]string{"*"}, []string{"device:*:*"}, true},
		{[]string{"broken"}, []string{"*"}, true},
		{[]string{"*"}, []string{"broken"}, true},
	} {
		assert.Equal(t, tc.reduced, permissionsReduced(tc.before, tc.after))
	}
	all := &Role{ID: uuid.New(), DataScope: DataScopeAll}
	self := &Role{ID: uuid.New(), DataScope: DataScopeSelf}
	dept := &Role{ID: uuid.New(), DataScope: DataScopeDepartment}
	custom := &Role{ID: uuid.New(), DataScope: DataScopeCustom, CustomDepartmentIDs: []uuid.UUID{uuid.New()}}
	assert.True(t, subjectRolesInterrupted([]*Role{all, self}, []*Role{all}), "移除角色必须递增代次")
	assert.False(t, subjectRolesInterrupted([]*Role{all}, []*Role{all, custom}))
	assert.True(t, subjectRolesInterrupted([]*Role{self}, []*Role{self, dept}))
	assert.False(t, subjectRolesInterrupted([]*Role{dept}, []*Role{self, dept}))
	assert.False(t, subjectRolesInterrupted(nil, []*Role{custom}))
	assert.False(t, roleInterrupted(custom, all))
	assert.True(t, roleInterrupted(all, self))
	assert.False(t, roleInterrupted(dept, dept.Clone()))
	assert.False(t, roleInterrupted(custom, custom.Clone()))
	next := custom.Clone()
	next.CustomDepartmentIDs = nil
	assert.True(t, roleInterrupted(custom, next))
}

func TestAppScopeContinuity(t *testing.T) {
	t.Parallel()
	p := appUpdatePlan{before: &appState{app: &App{}}}
	assert.False(t, p.interrupted())
	p.patch.Scopes = new([]string{"device:device:read"})
	assert.True(t, p.interrupted(), "空 scopes 表示不另加限制")
	p.before.app.Scopes = []string{"device:device:read"}
	p.patch.Scopes = new([]string{"device:*:*"})
	assert.False(t, p.interrupted())
	p.patch.Scopes = new([]string{})
	assert.False(t, p.interrupted())
	p.ownerChanged = true
	assert.True(t, p.interrupted())
	p.ownerChanged, p.rolesChanged = false, true
	p.before.roles = []*Role{{ID: uuid.New(), DataScope: DataScopeAll}}
	assert.True(t, p.interrupted())
}

func TestTenantGrantContinuity(t *testing.T) {
	t.Parallel()
	cat := &Catalog{planIdx: map[string]*Plan{
		"basic":    {DefaultStorageTier: StorageTierD30},
		"standard": {DefaultStorageTier: StorageTierD90},
	}}
	view := func(plan string, features ...string) *TenantView {
		return &TenantView{Tenant: &Tenant{PlanCode: plan}, Features: features}
	}
	assert.False(t, tenantGrantReduced(cat, view("basic"), view("basic", FeatureOpenAPI)))
	assert.False(t, tenantGrantReduced(cat, view("basic"), view("standard")))
	assert.True(t, tenantGrantReduced(cat, view("standard", FeatureOpenAPI), view("standard")))
	assert.True(t, tenantGrantReduced(cat, view("standard"), view("basic")))
	assert.True(t, tenantGrantReduced(cat, view("retired"), view("standard")))
	before, after := view("basic"), view("basic")
	before.Tenant.StorageTier, after.Tenant.StorageTier = StorageTierD365, StorageTierD365
	after.Tenant.QuotaOverrides = map[string]int64{"rules_per_tenant": 1}
	assert.False(t, tenantGrantReduced(cat, before, after))
	after.Tenant.StorageTier = StorageTierD90
	assert.True(t, tenantGrantReduced(cat, before, after))
	assert.False(t, tenantGrantReduced(cat, after, before))
}
