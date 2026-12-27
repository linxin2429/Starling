package biz_test

import (
	"context"
	"errors"
	"strings"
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

// 用户用例测试的公共环境（标识符带 user 前缀，避免与其他子领域的测试冲突）。

var (
	userAdminID  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000a1")
	userTargetID = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000b1")
	userDeptA    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d1")
	userDeptB    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d2")
	userRoleOps  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000c1")
	userRoleView = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000c2")
	userNow      = time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)
	errUserBoom  = errors.New("boom")
)

// userAdminPerms 是测试调用方（系统管理员）的有效权限，覆盖目录版本 7 的 tenant_admin。
var userAdminPerms = []string{
	"iam:*:*", "device:*:*", "pki:deviceCertificate:*",
	"product:product:*", "product:thingModel:*", "product:topicClass:*", "product:script:*", "product:category:read",
	"connector:deviceSession:*", "command:command:*", "command:property:*", "command:service:*", "command:message:*", "command:broadcast:*",
	"data:property:read", "data:eventLog:read", "data:statusLog:read", "data:messageLog:read", "data:connectionLog:read", "data:messageTrace:read",
}

// userFakeSealer 以「enc:<值>」作为密文，可注入错误。
type userFakeSealer struct {
	sealErr, openErr error
	seals, opens     int
}

func (s *userFakeSealer) Seal(_ context.Context, _, _ uuid.UUID, pii biz.UserPII) (biz.SealedPII, error) {
	s.seals++
	if s.sealErr != nil {
		return biz.SealedPII{}, s.sealErr
	}
	return userSealed(pii), nil
}

func (s *userFakeSealer) Open(_ context.Context, _, _ uuid.UUID, sealed biz.SealedPII) (biz.UserPII, error) {
	s.opens++
	if s.openErr != nil {
		return biz.UserPII{}, s.openErr
	}
	return biz.UserPII{
		Email: strings.TrimPrefix(string(sealed.EmailCipher), "enc:"),
		Phone: strings.TrimPrefix(string(sealed.PhoneCipher), "enc:"),
	}, nil
}

// userSealed 返回 userFakeSealer 对 pii 的密文。
func userSealed(pii biz.UserPII) biz.SealedPII {
	var out biz.SealedPII
	if pii.Email != "" {
		out.EmailCipher, out.EmailHMAC, out.KeyVersion = []byte("enc:"+pii.Email), []byte("h"), 1
	}
	if pii.Phone != "" {
		out.PhoneCipher, out.PhoneHMAC, out.KeyVersion = []byte("enc:"+pii.Phone), []byte("h"), 1
	}
	return out
}

// userEnv 是用户用例的测试环境：仓储为 mock，事务、事件与审计为记录型替身。
type userEnv struct {
	t        *testing.T
	users    *mock.MockUserRepo
	roles    *mock.MockRoleRepo
	deps     *mock.MockDepartmentRepo
	vrepo    *mock.MockVersionRepo
	sessions *mock.MockSessionRevokeRepo
	apps     *mock.MockAppOwnerRepo
	policies *mock.MockPolicyReader
	login    *mock.MockLoginStateStore
	metrics  *mock.MockUserMetrics
	sealer   *userFakeSealer
	hasher   *fakeHasher
	events   *recordingEvents
	auditor  *recordingAuditor
	tx       *fakeTx
	cat      *biz.Catalog
	ids      *seqIDs
	uc       *biz.UserUsecase
}

func newUserEnv(t *testing.T) *userEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	e := &userEnv{
		t: t, users: mock.NewMockUserRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl),
		deps: mock.NewMockDepartmentRepo(ctrl), vrepo: mock.NewMockVersionRepo(ctrl),
		sessions: mock.NewMockSessionRevokeRepo(ctrl), apps: mock.NewMockAppOwnerRepo(ctrl),
		policies: mock.NewMockPolicyReader(ctrl), login: mock.NewMockLoginStateStore(ctrl),
		metrics: mock.NewMockUserMetrics(ctrl), sealer: &userFakeSealer{}, hasher: &fakeHasher{},
		events: &recordingEvents{}, auditor: &recordingAuditor{}, tx: &fakeTx{}, cat: cat, ids: &seqIDs{n: 0x40},
	}
	e.uc = biz.NewUserUsecase(biz.UserDeps{
		Tx: e.tx, Callers: biz.NewCallerResolver(e.tx, e.roles, e.deps), Grants: biz.NewGrantChecker(cat),
		Users: e.users, Roles: e.roles, Departments: e.deps,
		Versions: biz.NewVersions(e.vrepo, e.sessions, e.apps, e.events, nil),
		Events:   e.events, Auditor: e.auditor, Policies: e.policies, Bounds: biz.DefaultPolicyBounds(),
		Passwords: biz.NewPasswords(e.hasher, weakSet{"password123!": true}), Sealer: e.sealer,
		LoginState: e.login, Metrics: e.metrics, Clock: clock.NewFake(userNow), IDs: e.ids,
	})
	return e
}

// as 返回携带调用方主体的 context；roles 非空时登记解析调用方权限的读取（返回 perms）。
func (e *userEnv) as(p *principal.Principal, perms ...string) context.Context {
	if len(p.Roles) > 0 {
		e.roles.EXPECT().GetRolesByCodes(gomock.Any(), uuid.MustParse(p.TenantID), p.Roles).
			Return([]*biz.Role{{Code: p.Roles[0], Permissions: perms}}, nil).AnyTimes()
	}
	return principal.WithPrincipal(e.t.Context(), p)
}

// admin 返回 ALL 范围的系统管理员调用方。
func (e *userEnv) admin() context.Context {
	return e.as(&principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), Roles: []string{"admin"},
		DataScope: principal.ScopeAll,
	}, userAdminPerms...)
}

// deptAdmin 返回只看部门 A（本部门）的管理员调用方。
func (e *userEnv) deptAdmin() context.Context {
	return e.as(&principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), Roles: []string{"dept"},
		DataScope: principal.ScopeOrg, OrgIDs: []string{userDeptA.String()},
	}, userAdminPerms...)
}

// self 返回 SELF 范围（只看自己创建的数据）的管理员调用方。
func (e *userEnv) self() context.Context {
	return e.as(&principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), Roles: []string{"self"},
		DataScope: principal.ScopeSelf,
	}, userAdminPerms...)
}

// subtree 返回「部门 A 及下级」范围的管理员调用方（可见性判定需要展开子树）。
func (e *userEnv) subtree() context.Context {
	return e.as(&principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), Roles: []string{"subtree"},
		DataScope: principal.ScopeOrgAndBelow, OrgIDs: []string{userDeptA.String()},
	}, userAdminPerms...)
}

// expectExpandFails 登记「部门 A 及下级」展开失败。
func (e *userEnv) expectExpandFails() {
	e.deps.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, []uuid.UUID{userDeptA}, gomock.Any()).Return(nil, errUserBoom)
}

// padm 返回平台超级管理员（代租户）调用方。
func (e *userEnv) padm() context.Context {
	return e.as(&principal.Principal{
		Type: principal.TypeUser, ID: userAdminID.String(), TenantID: tenantA.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(),
	})
}

// target 返回部门 A 中的测试目标用户。
func userTarget() *biz.User {
	return &biz.User{
		ID: userTargetID, TenantID: tenantA, Username: "zhang", DisplayName: "张三", DepartmentID: userDeptA,
		State: biz.UserActive, PasswordHash: "h:Old-Passw0rd!", PasswordHistory: []string{"h:Old-Passw0rd!"},
		PII: userSealed(biz.UserPII{Email: "zhang@example.com", Phone: "+8613800001234"}), AuthzVersion: 1,
		Revision: 3, CreatedAt: userNow, UpdatedAt: userNow, CreatedBy: "user:" + userAdminID.String(),
	}
}

// userRole 返回自定义角色。
func userRole(id uuid.UUID, scope biz.DataScope, perms ...string) *biz.Role {
	return &biz.Role{ID: id, TenantID: tenantA, Code: "r" + id.String()[34:], DataScope: scope, Permissions: perms}
}

// template 返回引用模板的内置角色。
func (e *userEnv) template(code string) *biz.Role {
	tpl, ok := e.cat.Template(code)
	require.True(e.t, ok, code)
	return &biz.Role{
		ID: uuid.New(), TenantID: tenantA, Code: code, TemplateCode: code, DataScope: tpl.DataScope,
		Permissions: tpl.Permissions,
	}
}

// expectLocked 登记对目标用户的 FOR UPDATE 读取与角色读取。
func (e *userEnv) expectLocked(u *biz.User, roles ...*biz.Role) {
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, u.ID, biz.LockUpdate).Return(u, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, u.ID).Return(roles, nil)
}

// expectLockTenant 登记租户级锁。
func (e *userEnv) expectLockTenant() {
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
}

// with 返回用户的修改副本。
func userWith(u *biz.User, mutate func(*biz.User)) *biz.User {
	c := u.Clone()
	mutate(c)
	return c
}

// assertReason 断言错误的 reason。
func assertUserReason(t *testing.T, err error, reason string) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, reason, errorx.ReasonOf(err), "%v", err)
}

// auditActions 返回记录的审计（entity.action）。
func (e *userEnv) auditActions() []string {
	out := make([]string, 0, len(e.auditor.entries))
	for i := range e.auditor.entries {
		out = append(out, e.auditor.entries[i].Entity+"."+e.auditor.entries[i].Action)
	}
	return out
}
