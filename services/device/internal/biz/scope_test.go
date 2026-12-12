package biz

import (
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

var (
	scopeTenant = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ab")
	otherTenant = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ac")
	deptA       = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000a")
	deptB       = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000b")
	deptChild   = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000a1")
)

const (
	userID   = "0193a1b2-0000-7000-8000-000000000101"
	selfUser = "user:" + userID
	otherApp = "app:0193a1b2-0000-7000-8000-000000000202"
)

func userPrincipal(scope principal.DataScope, orgs ...uuid.UUID) *principal.Principal {
	p := &principal.Principal{Type: principal.TypeUser, ID: userID, TenantID: scopeTenant.String(), DataScope: scope}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	return p
}

// expanded 模拟 ScopeResolver：把「本部门及下级」的部门 A 展开为 A 与其下级。
func expanded(f authz.ScopeFilter) authz.ScopeFilter {
	if f.IncludeSubOrgs {
		f.OrgIDs, f.IncludeSubOrgs = append(f.OrgIDs, deptChild.String()), false
	}
	return f
}

// TestVisibleFiveScopes 覆盖数据范围判定：五种范围（及未指定）× 设备部门（A、A 的下级、B、无）× 创建者（本人、他人）。
func TestVisibleFiveScopes(t *testing.T) {
	t.Parallel()
	owners := map[string]Owner{
		"dept_a_by_other":     {TenantID: scopeTenant, OrgID: deptA, CreatedBy: otherApp},
		"dept_child_by_other": {TenantID: scopeTenant, OrgID: deptChild, CreatedBy: otherApp},
		"dept_b_by_other":     {TenantID: scopeTenant, OrgID: deptB, CreatedBy: otherApp},
		"no_dept_by_other":    {TenantID: scopeTenant, CreatedBy: otherApp},
		"no_dept_by_self":     {TenantID: scopeTenant, CreatedBy: selfUser},
		"dept_b_by_self":      {TenantID: scopeTenant, OrgID: deptB, CreatedBy: selfUser},
		"other_tenant":        {TenantID: otherTenant, OrgID: deptA, CreatedBy: selfUser},
	}
	tests := []struct {
		name    string
		p       *principal.Principal
		visible []string
	}{
		{"all", userPrincipal(principal.ScopeAll), []string{
			"dept_a_by_other", "dept_child_by_other", "dept_b_by_other", "no_dept_by_other", "no_dept_by_self",
			"dept_b_by_self",
		}},
		{"org_and_below", userPrincipal(principal.ScopeOrgAndBelow, deptA), []string{
			"dept_a_by_other", "dept_child_by_other",
		}},
		{"org", userPrincipal(principal.ScopeOrg, deptA), []string{"dept_a_by_other"}},
		{"custom", userPrincipal(principal.ScopeCustom, deptA, deptB), []string{
			"dept_a_by_other", "dept_b_by_other", "dept_b_by_self",
		}},
		{"self", userPrincipal(principal.ScopeSelf), []string{"no_dept_by_self", "dept_b_by_self"}},
		{"unspecified", userPrincipal(principal.ScopeUnspecified, deptA), nil},
		{"platform_admin", &principal.Principal{
			Type: principal.TypeUser, ID: userID, TenantID: scopeTenant.String(), PlatformAdmin: true,
			HomeTenantID: PlatformTenantID.String(),
		}, []string{
			"dept_a_by_other", "dept_child_by_other", "dept_b_by_other", "no_dept_by_other", "no_dept_by_self",
			"dept_b_by_self",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, err := ScopeFrom(principal.WithPrincipal(context.Background(), tt.p))
			require.NoError(t, err)
			f = expanded(f)
			for name, o := range owners {
				assert.Equal(t, slices.Contains(tt.visible, name), Visible(f, o), name)
			}
		})
	}
}

func TestVisibleRequiresExpandedScope(t *testing.T) {
	t.Parallel()
	f, err := ScopeFrom(principal.WithPrincipal(context.Background(), userPrincipal(principal.ScopeOrgAndBelow, deptA)))
	require.NoError(t, err)
	assert.False(t, Visible(f, Owner{TenantID: scopeTenant, OrgID: deptA}), "未展开的本部门及下级 fail closed")
	assert.Error(t, CheckDepartment(f, deptA), "未展开时不能判定部门")
}

func TestScopeFromErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ctx  context.Context
		want errorx.Code
	}{
		{"no_principal", context.Background(), errorx.CodeUnauthenticated},
		{"service_without_tenant", principal.WithPrincipal(context.Background(),
			&principal.Principal{Type: principal.TypeService, ID: "product"}), errorx.CodePermissionDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ScopeFrom(tt.ctx)
			assert.Equal(t, tt.want, errorx.CodeOf(err))
		})
	}
}

// TestCheckDepartment 覆盖创建与改部门的规则（D9）：全部与本人范围可空；部门类范围必填且须在范围内。
func TestCheckDepartment(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		p       *principal.Principal
		org     uuid.UUID
		wantErr bool
	}{
		{"all_empty", userPrincipal(principal.ScopeAll), uuid.Nil, false},
		{"all_any_dept", userPrincipal(principal.ScopeAll), deptB, false},
		{"self_empty", userPrincipal(principal.ScopeSelf), uuid.Nil, false},
		{"self_any_dept", userPrincipal(principal.ScopeSelf), deptB, false},
		{"org_and_below_child", userPrincipal(principal.ScopeOrgAndBelow, deptA), deptChild, false},
		{"org_and_below_outside", userPrincipal(principal.ScopeOrgAndBelow, deptA), deptB, true},
		{"org_and_below_empty", userPrincipal(principal.ScopeOrgAndBelow, deptA), uuid.Nil, true},
		{"org_own", userPrincipal(principal.ScopeOrg, deptA), deptA, false},
		{"org_child", userPrincipal(principal.ScopeOrg, deptA), deptChild, true},
		{"custom_member", userPrincipal(principal.ScopeCustom, deptA, deptB), deptB, false},
		{"custom_empty", userPrincipal(principal.ScopeCustom, deptA, deptB), uuid.Nil, true},
		{"unspecified", userPrincipal(principal.ScopeUnspecified, deptA), deptA, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f, err := ScopeFrom(principal.WithPrincipal(context.Background(), tt.p))
			require.NoError(t, err)
			err = CheckDepartment(expanded(f), tt.org)
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrDeviceDepartmentInvalid)
			want := ""
			if tt.org != uuid.Nil {
				want = "departments/" + tt.org.String()
			}
			assert.Equal(t, want, errorx.From(err).Metadata()["department"])
		})
	}
}

func TestScopeSnapshot(t *testing.T) {
	t.Parallel()
	depts := []string{deptA.String(), deptB.String()}
	tests := []struct {
		name string
		snap ScopeSnapshot
		want authz.ScopeFilter
	}{
		{
			"all",
			ScopeSnapshot{DataScope: principal.ScopeAll},
			authz.ScopeFilter{TenantID: scopeTenant.String(), Unrestricted: true},
		},
		{
			"org_and_below",
			ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow, DepartmentIDs: depts},
			authz.ScopeFilter{TenantID: scopeTenant.String(), OrgIDs: depts, IncludeSubOrgs: true},
		},
		{
			"org",
			ScopeSnapshot{DataScope: principal.ScopeOrg, DepartmentIDs: depts[:1]},
			authz.ScopeFilter{TenantID: scopeTenant.String(), OrgIDs: depts[:1]},
		},
		{
			"custom",
			ScopeSnapshot{DataScope: principal.ScopeCustom, DepartmentIDs: depts},
			authz.ScopeFilter{TenantID: scopeTenant.String(), OrgIDs: depts},
		},
		{
			"self",
			ScopeSnapshot{DataScope: principal.ScopeSelf, Creator: selfUser, DepartmentIDs: depts},
			authz.ScopeFilter{TenantID: scopeTenant.String(), CreatorID: selfUser},
		},
		{"unspecified_fail_closed", ScopeSnapshot{DepartmentIDs: depts}, authz.ScopeFilter{TenantID: scopeTenant.String()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := tt.snap.Filter(scopeTenant)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
	_, err := ScopeSnapshot{DataScope: principal.ScopeSelf}.Filter(scopeTenant)
	assert.Equal(t, "本人范围必须给出发起者", errorx.From(err).Metadata()["field.scope.creator"])

	// 主体 → 快照：平台管理员为全部；其他取主体的范围、部门与 created_by
	assert.Equal(t, ScopeSnapshot{}, SnapshotOf(nil))
	p := userPrincipal(principal.ScopeOrg, deptA)
	snap := SnapshotOf(p)
	assert.Equal(t, ScopeSnapshot{DataScope: principal.ScopeOrg, DepartmentIDs: []string{deptA.String()}, Creator: selfUser},
		snap)
	p.OrgIDs[0] = deptB.String()
	assert.Equal(t, deptA.String(), snap.DepartmentIDs[0], "快照不与主体共享切片")
	admin := &principal.Principal{Type: principal.TypeUser, ID: userID, PlatformAdmin: true, DataScope: principal.ScopeOrg}
	assert.Equal(t, ScopeSnapshot{DataScope: principal.ScopeAll, Creator: selfUser}, SnapshotOf(admin))
}

// TestSnapshotMatchesScopeFrom 断言快照与实时判定（ScopeFrom）对各类主体得到相同的范围：快照不能比实时范围更大（D9）。
func TestSnapshotMatchesScopeFrom(t *testing.T) {
	t.Parallel()
	tenant := scopeTenant.String()
	tests := []struct {
		name string
		p    *principal.Principal
		want ScopeSnapshot
	}{
		{
			"app_with_platform_admin_flag",
			&principal.Principal{
				Type: principal.TypeApp, ID: "0193a1b2-0000-7000-8000-000000000202", TenantID: tenant,
				PlatformAdmin: true, DataScope: principal.ScopeOrg, OrgIDs: []string{deptA.String()},
			},
			ScopeSnapshot{DataScope: principal.ScopeOrg, DepartmentIDs: []string{deptA.String()}, Creator: otherApp},
		},
		{
			"service",
			&principal.Principal{Type: principal.TypeService, ID: "product", TenantID: tenant},
			ScopeSnapshot{DataScope: principal.ScopeAll, Creator: "system:product"},
		},
		{
			"device",
			&principal.Principal{
				Type: principal.TypeDevice, ID: "d1", TenantID: tenant, PlatformAdmin: true,
				DataScope: principal.ScopeAll,
			},
			ScopeSnapshot{Creator: "device:d1"},
		},
		{
			"user_platform_admin",
			&principal.Principal{Type: principal.TypeUser, ID: userID, TenantID: tenant, PlatformAdmin: true},
			ScopeSnapshot{DataScope: principal.ScopeAll, Creator: selfUser},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snap := SnapshotOf(tt.p)
			assert.Equal(t, tt.want, snap)
			live, err := ScopeFrom(principal.WithPrincipal(context.Background(), tt.p))
			require.NoError(t, err)
			fromSnap, err := snap.Filter(scopeTenant)
			require.NoError(t, err)
			assert.Equal(t, live, fromSnap, "快照与实时判定一致")
		})
	}
}

func TestRequireAllScopeAndTaskVisible(t *testing.T) {
	t.Parallel()
	all := authz.ScopeFilter{TenantID: scopeTenant.String(), Unrestricted: true}
	self := authz.ScopeFilter{TenantID: scopeTenant.String(), CreatorID: selfUser}
	org := authz.ScopeFilter{TenantID: scopeTenant.String(), OrgIDs: []string{deptA.String()}}
	require.NoError(t, RequireAllScope(all))
	for _, f := range []authz.ScopeFilter{self, org} {
		err := RequireAllScope(f)
		require.ErrorIs(t, err, ErrPermissionDenied)
		assert.Equal(t, "data_scope", errorx.From(err).Metadata()["check"])
	}
	tests := []struct {
		name      string
		f         authz.ScopeFilter
		caller    string
		createdBy string
		want      bool
	}{
		{"all_sees_others", all, selfUser, otherApp, true},
		{"org_sees_own", org, selfUser, selfUser, true},
		{"org_not_others", org, selfUser, otherApp, false},
		{"self_not_others", self, selfUser, otherApp, false},
		{"empty_caller", org, "", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, TaskVisible(tt.f, tt.caller, tt.createdBy))
		})
	}
}
