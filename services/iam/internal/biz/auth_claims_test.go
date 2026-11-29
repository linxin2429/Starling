package biz_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// authTruncations 记录数据范围收窄的指标。
type authTruncations struct{ n int }

func (m *authTruncations) DataScopeTruncated() { m.n++ }

// authCustomDepartments 返回 n 个按 ID 升序的部门 ID。
func authCustomDepartments(n int) []uuid.UUID {
	out := make([]uuid.UUID, n)
	for i := range out {
		out[i] = uuid.UUID{0: 0x01, 14: byte(i >> 8), 15: byte(i)}
	}
	return out
}

func TestSubjectGrantsForUser(t *testing.T) {
	t.Parallel()
	home := &biz.Department{ID: authDeptID, TenantID: tenantA, Path: biz.ChildDepartmentPath("", authDeptID)}
	custom := authCustomDepartments(51)
	role := func(code string, scope biz.DataScope, perms []string, deps ...uuid.UUID) *biz.Role {
		return &biz.Role{
			ID: uuid.New(), TenantID: tenantA, Code: code, DataScope: scope, Permissions: perms, CustomDepartmentIDs: deps,
		}
	}
	padmRole := &biz.Role{
		ID: uuid.New(), Code: biz.TemplatePlatformSuperAdmin, TemplateCode: biz.TemplatePlatformSuperAdmin,
		DataScope: biz.DataScopeAll, Permissions: []string{"*:*:*"},
	}
	cases := []struct {
		name      string
		dept      uuid.UUID
		platform  bool
		roles     []*biz.Role
		setup     func(deps *mock.MockDepartmentRepo)
		want      biz.SubjectGrant
		truncated int
	}{
		{
			name: "无角色：ORG 且 orgs 为空（什么都看不到）",
			want: biz.SubjectGrant{RoleCodes: []string{}, Scope: biz.ComposedScope{Scope: biz.DataScopeDepartment}},
		},
		{
			name:  "ALL，权限取并集升序去重",
			roles: []*biz.Role{role("b", biz.DataScopeSelf, []string{"iam:user:read", "device:*:*"}), role("a", biz.DataScopeAll, []string{"iam:user:read"})},
			want: biz.SubjectGrant{
				RoleCodes: []string{"a", "b"}, Permissions: []string{"device:*:*", "iam:user:read"},
				Scope: biz.ComposedScope{Scope: biz.DataScopeAll},
			},
		},
		{
			name: "本部门及下级", dept: authDeptID,
			roles: []*biz.Role{role("r", biz.DataScopeDepartmentAndBelow, nil)},
			setup: func(deps *mock.MockDepartmentRepo) {
				deps.EXPECT().GetDepartment(gomock.Any(), tenantA, authDeptID, biz.LockNone).Return(home, nil)
			},
			want: biz.SubjectGrant{
				RoleCodes: []string{"r"},
				Scope:     biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{authDeptID}},
			},
		},
		{
			name: "本人部门已删除按没有部门", dept: authDeptID,
			roles: []*biz.Role{role("r", biz.DataScopeDepartment, nil)},
			setup: func(deps *mock.MockDepartmentRepo) {
				deps.EXPECT().GetDepartment(gomock.Any(), tenantA, authDeptID, biz.LockNone).
					Return(nil, biz.ErrDepartmentNotFound)
			},
			want: biz.SubjectGrant{RoleCodes: []string{"r"}, Scope: biz.ComposedScope{Scope: biz.DataScopeDepartment}},
		},
		{
			name:  "自定义部门已删除的被忽略",
			roles: []*biz.Role{role("c", biz.DataScopeCustom, nil, custom[0], custom[1])},
			setup: func(deps *mock.MockDepartmentRepo) {
				deps.EXPECT().GetDepartments(gomock.Any(), tenantA, custom[:2], biz.LockNone).
					Return([]*biz.Department{{ID: custom[1]}}, nil)
			},
			want: biz.SubjectGrant{
				RoleCodes: []string{"c"}, Scope: biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: custom[1:2]},
			},
		},
		{
			name:  "超过 50 个部门截断并计指标",
			roles: []*biz.Role{role("c", biz.DataScopeCustom, nil, custom...)},
			setup: func(deps *mock.MockDepartmentRepo) {
				all := make([]*biz.Department, len(custom))
				for i, id := range custom {
					all[i] = &biz.Department{ID: id}
				}
				deps.EXPECT().GetDepartments(gomock.Any(), tenantA, custom, biz.LockNone).Return(all, nil)
			},
			want: biz.SubjectGrant{
				RoleCodes: []string{"c"},
				Scope:     biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: custom[:50], Truncated: true},
			},
			truncated: 1,
		},
		{
			name: "padm：平台租户 + 模板角色", platform: true, roles: []*biz.Role{padmRole},
			want: biz.SubjectGrant{
				RoleCodes: []string{biz.TemplatePlatformSuperAdmin}, Permissions: []string{"*:*:*"},
				Scope: biz.ComposedScope{Scope: biz.DataScopeAll}, PlatformAdmin: true,
			},
		},
		{
			name: "非平台租户绑定同编码角色不算 padm", roles: []*biz.Role{padmRole},
			want: biz.SubjectGrant{
				RoleCodes: []string{biz.TemplatePlatformSuperAdmin}, Permissions: []string{"*:*:*"},
				Scope: biz.ComposedScope{Scope: biz.DataScopeAll},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			roles, deps := mock.NewMockRoleRepo(ctrl), mock.NewMockDepartmentRepo(ctrl)
			m := &authTruncations{}
			u := authUser(tenantA)
			u.DepartmentID = c.dept
			roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return(c.roles, nil)
			if c.setup != nil {
				c.setup(deps)
			}
			got, err := biz.NewSubjectGrants(roles, deps, biz.NewDataScopeComposer(m)).ForUser(t.Context(), u, c.platform)
			require.NoError(t, err)
			c.want.Roles = c.roles
			if len(got.Permissions) == 0 {
				got.Permissions = nil
			}
			assert.Equal(t, c.want, got)
			assert.Equal(t, c.truncated, m.n)
		})
	}
}

func TestSubjectGrantsForUserErrors(t *testing.T) {
	t.Parallel()
	custom := authCustomDepartments(1)
	cases := []struct {
		name  string
		setup func(roles *mock.MockRoleRepo, deps *mock.MockDepartmentRepo)
	}{
		{"角色", func(roles *mock.MockRoleRepo, _ *mock.MockDepartmentRepo) {
			roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return(nil, errAuthBoom)
		}},
		{"本人部门", func(roles *mock.MockRoleRepo, deps *mock.MockDepartmentRepo) {
			roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return(nil, nil)
			deps.EXPECT().GetDepartment(gomock.Any(), tenantA, authDeptID, biz.LockNone).Return(nil, errAuthBoom)
		}},
		{"自定义部门", func(roles *mock.MockRoleRepo, deps *mock.MockDepartmentRepo) {
			roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).
				Return([]*biz.Role{{Code: "c", DataScope: biz.DataScopeCustom, CustomDepartmentIDs: custom}}, nil)
			deps.EXPECT().GetDepartment(gomock.Any(), tenantA, authDeptID, biz.LockNone).Return(nil, biz.ErrDepartmentNotFound)
			deps.EXPECT().GetDepartments(gomock.Any(), tenantA, custom, biz.LockNone).Return(nil, errAuthBoom)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			roles, deps := mock.NewMockRoleRepo(ctrl), mock.NewMockDepartmentRepo(ctrl)
			c.setup(roles, deps)
			u := authUser(tenantA)
			u.DepartmentID = authDeptID
			_, err := biz.NewSubjectGrants(roles, deps, biz.NewDataScopeComposer(nil)).ForUser(t.Context(), u, false)
			require.ErrorIs(t, err, errAuthBoom)
		})
	}
}

// TestAuthIssueClaimsOrder 断言签发声明先读 perm_version、再读角色（交错时只会得到「旧 pv + 新数据范围」）。
func TestAuthIssueClaimsOrder(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.known(authPolicy(nil), authUser(tenantA))
	anyArg := gomock.Any()
	e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(authTenant(), nil)
	e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockUpdate).Return(authUser(tenantA), nil)
	gomock.InOrder(
		e.settings.EXPECT().GetTenantSetting(anyArg, tenantA).Return(&biz.TenantSetting{PermVersion: 8}, nil),
		e.roles.EXPECT().SubjectRoles(anyArg, tenantA, biz.SubjectUser, authUserID).Return(nil, errAuthBoom),
	)
	_, err := e.uc().Login(t.Context(), authInput(nil))
	require.ErrorIs(t, err, errAuthBoom)
}
