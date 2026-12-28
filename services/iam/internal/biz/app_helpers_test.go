package biz_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

// 应用用例测试的公共环境（标识符带 app 前缀，避免与其他子领域的测试冲突）。调用方 ID 沿用 userAdminID，
// 部门沿用 userDeptA / userDeptB。

var (
	appID      = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e1")
	appOwnerID = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e2")
	appUserV   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e3")
	appRoleLow = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000c5")
	appRoleHi  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000c6")
	appNow     = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
)

// appEnv 是应用用例的测试环境：仓储为 mock，事务、事件与审计为记录型替身。
type appEnv struct {
	t       *testing.T
	apps    *mock.MockAppRepo
	keys    *mock.MockAccessKeyRepo
	roles   *mock.MockRoleRepo
	users   *mock.MockUserRepo
	deps    *mock.MockDepartmentRepo
	vrepo   *mock.MockVersionRepo
	tenants *mock.MockTenantReader
	events  *recordingEvents
	auditor *recordingAuditor
	tx      *fakeTx
	sealer  *mock.MockSecretSealer
	creds   *mock.MockCredentialGenerator
	cat     *biz.Catalog
	// plan 为租户 A 的套餐（standard 含 open_api，basic 不含）。
	plan    string
	callers int
	uc      *biz.AppUsecase
}

func newAppEnv(t *testing.T) *appEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	e := &appEnv{
		t: t, apps: mock.NewMockAppRepo(ctrl), keys: mock.NewMockAccessKeyRepo(ctrl),
		roles: mock.NewMockRoleRepo(ctrl), users: mock.NewMockUserRepo(ctrl), deps: mock.NewMockDepartmentRepo(ctrl),
		vrepo: mock.NewMockVersionRepo(ctrl), tenants: mock.NewMockTenantReader(ctrl), events: &recordingEvents{},
		auditor: &recordingAuditor{}, tx: &fakeTx{}, cat: cat, plan: "standard",
		sealer: mock.NewMockSecretSealer(ctrl), creds: mock.NewMockCredentialGenerator(ctrl),
	}
	e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).DoAndReturn(func(context.Context, uuid.UUID) (*biz.Tenant, error) {
		return &biz.Tenant{ID: tenantA, State: biz.TenantActive, PlanCode: e.plan}, nil
	}).AnyTimes()
	e.uc = biz.NewAppUsecase(biz.AppDeps{
		Tx: e.tx, Callers: biz.NewCallerResolver(e.tx, e.roles, e.deps), Grants: biz.NewGrantChecker(cat),
		Features: biz.NewFeatureGate(cat, e.tenants, nil), Apps: e.apps, Keys: e.keys, Roles: e.roles,
		Users: e.users, Departments: e.deps,
		Versions: biz.NewVersions(e.vrepo, mock.NewMockSessionRevokeRepo(ctrl), mock.NewMockAppOwnerRepo(ctrl),
			e.events, nil),
		Events: e.events, Auditor: e.auditor, Sealer: e.sealer,
		Credentials: e.creds, Clock: clock.NewFake(appNow), IDs: &seqIDs{n: 0x60},
	})
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochApp, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	return e
}

// caller 返回租户 A 的用户调用方：数据范围 ds（部门为 orgs），有效权限 perms（经 GetRolesByCodes 读取）。
func (e *appEnv) caller(ds principal.DataScope, orgs []uuid.UUID, perms ...string) context.Context {
	e.callers++
	code := "c" + strconv.Itoa(e.callers) // 每个调用方的角色编码不同，权限读取互不干扰
	p := &principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), Roles: []string{code},
		DataScope: ds,
	}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	e.roles.EXPECT().GetRolesByCodes(gomock.Any(), tenantA, p.Roles).
		Return([]*biz.Role{{Code: code, Permissions: perms}}, nil).AnyTimes()
	return principal.WithPrincipal(e.t.Context(), p)
}

// admin 返回 ALL 范围的系统管理员。
func (e *appEnv) admin() context.Context {
	return e.caller(principal.ScopeAll, nil, "iam:*:*", "device:*:*")
}

// low 返回 ALL 范围、只持有应用管理与 device:*:read 的低权限应用管理员。
func (e *appEnv) low() context.Context {
	return e.caller(principal.ScopeAll, nil, "iam:app:*", "iam:accessKey:*", "device:*:read")
}

// dept 返回只看部门 A（本部门）的应用管理员。
func (e *appEnv) dept() context.Context {
	return e.caller(principal.ScopeOrg, []uuid.UUID{userDeptA}, "iam:*:*", "device:*:*")
}

// self 返回 SELF 范围的应用管理员。
func (e *appEnv) self() context.Context {
	return e.caller(principal.ScopeSelf, nil, "iam:*:*", "device:*:*")
}

// padm 返回平台超级管理员代租户 A。
func (e *appEnv) padm() context.Context {
	return principal.WithPrincipal(e.t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(), DataScope: principal.ScopeAll,
	})
}

// appApp 返回测试应用（负责人 appOwnerID，由调用方创建，revision 3）。
func appApp() *biz.App {
	return &biz.App{
		ID: appID, TenantID: tenantA, DisplayName: "订单同步", Description: "d", State: biz.AppStateActive,
		OwnerUserID: appOwnerID, Revision: 3, CreatedAt: appNow, UpdatedAt: appNow,
		CreatedBy: "user:" + userAdminID.String(), UpdatedBy: "user:" + userAdminID.String(),
	}
}

// appWith 返回应用的修改副本。
func appWith(a *biz.App, mutate func(*biz.App)) *biz.App {
	c := a.Clone()
	mutate(c)
	return c
}

// appUser 返回部门 dept 中的有效用户。
func appUser(id, dept uuid.UUID) *biz.User {
	return &biz.User{
		ID: id, TenantID: tenantA, Username: "u" + id.String()[34:], DepartmentID: dept, State: biz.UserActive,
		Revision: 1, CreatedBy: "user:" + userAdminID.String(),
	}
}

// appDept 返回根部门 id。
func appDept(id uuid.UUID) *biz.Department {
	return &biz.Department{ID: id, TenantID: tenantA, Path: biz.ChildDepartmentPath("", id), Depth: 1}
}

// lowRole 返回低权限角色（device:*:read，ALL）；hiRole 返回高权限角色（device:*:*，ALL）。
func lowRole() *biz.Role { return userRole(appRoleLow, biz.DataScopeAll, "device:*:read") }

func hiRole() *biz.Role { return userRole(appRoleHi, biz.DataScopeAll, "device:*:*") }

// expectGet 登记应用的读取（lock 为锁模式），返回一个独立副本。
func (e *appEnv) expectGet(a *biz.App, lock biz.LockMode) {
	e.apps.EXPECT().GetApp(gomock.Any(), tenantA, a.ID, lock).Return(a.Clone(), nil)
}

// expectLoad 登记应用全貌的读取：角色、负责人（nil 表示已删除）与负责人部门；full 时登记自定义部门。
func (e *appEnv) expectLoad(a *biz.App, roles []*biz.Role, owner *biz.User, full bool) {
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, a.ID).Return(roles, nil)
	e.expectOwnerRead(a.OwnerUserID, owner)
	if !full {
		return
	}
	var custom []uuid.UUID
	for _, r := range roles {
		if r.DataScope == biz.DataScopeCustom {
			custom = append(custom, r.CustomDepartmentIDs...)
		}
	}
	if len(custom) > 0 {
		deps := make([]*biz.Department, 0, len(custom))
		for _, id := range custom {
			deps = append(deps, appDept(id))
		}
		e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockNone).Return(deps, nil)
	}
}

// expectOwnerRead 登记不加锁读取负责人 id（owner 为 nil 表示已删除）及其部门。
func (e *appEnv) expectOwnerRead(id uuid.UUID, owner *biz.User) {
	if owner == nil {
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, id, biz.LockNone).Return(nil, biz.ErrUserNotFound)
		return
	}
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, id, biz.LockNone).Return(owner, nil)
	if owner.DepartmentID != uuid.Nil {
		e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, owner.DepartmentID, biz.LockNone).
			Return(appDept(owner.DepartmentID), nil)
	}
}

// expectLockTenant 登记租户级锁。
func (e *appEnv) expectLockTenant() *gomock.Call {
	return e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
}

// expectKeys 登记应用全部 AK 的读取（app.changed 使用）。
func (e *appEnv) expectKeys(aks ...string) {
	e.keys.EXPECT().AccessKeyIDsOfApp(gomock.Any(), tenantA, appID).Return(aks, nil)
}

// auditActions 返回记录的审计（entity.action）。
func (e *appEnv) auditActions() []string {
	out := make([]string, 0, len(e.auditor.entries))
	for i := range e.auditor.entries {
		out = append(out, e.auditor.entries[i].Entity+"."+e.auditor.entries[i].Action)
	}
	return out
}

// appChanges 返回发布的 app.changed 载荷。
func (e *appEnv) appChanges() []biz.AppChanged {
	var out []biz.AppChanged
	for _, ev := range e.events.events {
		if p, ok := ev.Payload.(biz.AppChanged); ok {
			out = append(out, p)
		}
	}
	return out
}

// assertAppErr 断言错误的 reason 与 metadata（只比较给出的键）。
func assertAppErr(t *testing.T, err error, reason string, md map[string]string) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, reason, errorx.ReasonOf(err), "%v", err)
	got := errorx.From(err).Metadata()
	for k, v := range md {
		assert.Equal(t, v, got[k], "metadata %s: %v", k, err)
	}
}
