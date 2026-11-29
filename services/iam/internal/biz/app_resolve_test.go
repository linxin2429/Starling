package biz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/catalog"
)

// AK 解析的测试数据：租户 A 的 AK、密文与解密后的 SK；appResolveDeptC 为部门 A 的子部门。
var (
	appResolveAK     = biz.FormatAccessKeyID(tenantA, [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	appResolveCipher = []byte("sealed-secret")
	appResolveSecret = []byte("sk-plain-0123456789")
	appResolveDeptC  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d3")
)

// appResolveTx 记录只读快照的租户，并标记当前是否在快照内（断言 SK 在快照之外解密）。
type appResolveTx struct {
	tenants []uuid.UUID
	inside  bool
}

func (t *appResolveTx) InTx(context.Context, uuid.UUID, func(context.Context) error) error {
	return errors.New("AK 解析不应开启读写事务")
}

func (t *appResolveTx) InSnapshot(ctx context.Context, tid uuid.UUID, fn func(ctx context.Context) error) error {
	t.tenants = append(t.tenants, tid)
	t.inside = true
	defer func() { t.inside = false }()
	return fn(ctx)
}

// appResolveEnv 是 AK 解析的测试环境：仓储、加密与指标为 mock（未登记的调用即失败），合成器记录收窄次数。
type appResolveEnv struct {
	t       *testing.T
	tx      *appResolveTx
	tenants *mock.MockTenantReader
	apps    *mock.MockAppRepo
	keys    *mock.MockAccessKeyRepo
	roles   *mock.MockRoleRepo
	users   *mock.MockUserRepo
	deps    *mock.MockDepartmentRepo
	sealer  *mock.MockSecretSealer
	metrics *mock.MockAccessKeyMetrics
	trunc   *truncationCounter
	r       *biz.AccessKeyResolver
}

func newAppResolveEnv(t *testing.T) *appResolveEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &appResolveEnv{
		t: t, tx: &appResolveTx{}, tenants: mock.NewMockTenantReader(ctrl), apps: mock.NewMockAppRepo(ctrl),
		keys: mock.NewMockAccessKeyRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl), users: mock.NewMockUserRepo(ctrl),
		deps: mock.NewMockDepartmentRepo(ctrl), sealer: mock.NewMockSecretSealer(ctrl),
		metrics: mock.NewMockAccessKeyMetrics(ctrl), trunc: &truncationCounter{},
	}
	e.r = e.resolver(e.metrics)
	return e
}

// resolver 以 e 的依赖构造解析器（metrics 可为 nil）。
func (e *appResolveEnv) resolver(metrics biz.AccessKeyMetrics) *biz.AccessKeyResolver {
	cat, err := catalog.Load()
	require.NoError(e.t, err)
	return biz.NewAccessKeyResolver(biz.AccessKeyResolverDeps{
		Tx: e.tx, Tenants: e.tenants, Features: biz.NewFeatureGate(cat, e.tenants, nil), Apps: e.apps, Keys: e.keys,
		Roles: e.roles, Users: e.users, Departments: e.deps, Sealer: e.sealer,
		Composer: biz.NewDataScopeComposer(e.trunc), Metrics: metrics, Clock: clock.NewFake(appNow),
	})
}

// apigw 返回 apigw 服务主体的 context。
func (e *appResolveEnv) apigw() context.Context {
	return principal.WithPrincipal(e.t.Context(), &principal.Principal{
		Type: principal.TypeService, ID: biz.AccessKeyResolverService,
	})
}

// appResolveTenant 返回开通 open_api 的正常租户 A（mutate 可修改）。
func appResolveTenant(mutate func(*biz.Tenant)) *biz.Tenant {
	t := &biz.Tenant{ID: tenantA, State: biz.TenantActive, PlanCode: "standard"}
	if mutate != nil {
		mutate(t)
	}
	return t
}

// appResolveKey 返回应用 appID 带密文的密钥（expire 为 nil 表示长期有效）。
func appResolveKey(expire *time.Time) *biz.AccessKey {
	k := appKey(expire)
	k.AccessKeyID = appResolveAK
	k.SecretCipher = appResolveCipher
	return k
}

func (e *appResolveEnv) expectTenant(t *biz.Tenant) {
	e.tenants.EXPECT().GetTenant(gomock.Any(), t.ID).Return(t, nil)
}

func (e *appResolveEnv) expectKey(k *biz.AccessKey) {
	e.keys.EXPECT().GetAccessKeyByAKID(gomock.Any(), tenantA, appResolveAK).Return(k, nil)
}

func (e *appResolveEnv) expectApp(a *biz.App) {
	e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockNone).Return(a, nil)
}

// expectState 登记应用全貌的读取：角色、负责人（nil 表示已删除）与其部门；有自定义角色时读取自定义部门（返回 custom）。
func (e *appResolveEnv) expectState(roles []*biz.Role, owner *biz.User, custom ...*biz.Department) {
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).Return(roles, nil)
	if owner == nil {
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
	} else {
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).Return(owner, nil)
		if owner.DepartmentID != uuid.Nil {
			e.deps.EXPECT().GetDepartment(gomock.Any(), tenantA, owner.DepartmentID, biz.LockNone).
				Return(appDept(owner.DepartmentID), nil)
		}
	}
	for _, r := range roles {
		if r.DataScope == biz.DataScopeCustom {
			e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, gomock.Any(), biz.LockNone).Return(custom, nil)
			return
		}
	}
}

// expectUpToApp 登记租户、有效密钥与有效应用的读取。
func (e *appResolveEnv) expectUpToApp() {
	e.expectTenant(appResolveTenant(nil))
	e.expectKey(appResolveKey(nil))
	e.expectApp(appApp())
}

// expectOpen 登记 SK 解密，并断言它发生在快照之外、快照之后。
func (e *appResolveEnv) expectOpen(err error) {
	e.sealer.EXPECT().OpenSecret(gomock.Any(), tenantA, appKeyID, appResolveCipher).
		DoAndReturn(func(context.Context, uuid.UUID, uuid.UUID, []byte) ([]byte, error) {
			assert.False(e.t, e.tx.inside, "OpenSecret 必须在快照之外调用")
			assert.Len(e.t, e.tx.tenants, 1, "OpenSecret 必须在快照之后调用")
			if err != nil {
				return nil, err
			}
			return appResolveSecret, nil
		})
}

func TestAccessKeyResolverDeniesCallers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		p    *principal.Principal
	}{
		{name: "无主体"},
		{name: "用户主体", p: &principal.Principal{Type: principal.TypeUser, ID: "apigw", TenantID: tenantA.String()}},
		{name: "应用主体", p: &principal.Principal{Type: principal.TypeApp, ID: "apigw", TenantID: tenantA.String()}},
		{name: "其他服务", p: &principal.Principal{Type: principal.TypeService, ID: "device"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newAppResolveEnv(t)
			ctx := t.Context()
			if c.p != nil {
				ctx = principal.WithPrincipal(ctx, c.p)
			}
			e.metrics.EXPECT().AccessKeyResolved("denied")
			_, err := e.r.Resolve(ctx, appResolveAK)
			require.Error(t, err)
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
			assert.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err))
			assert.Empty(t, e.tx.tenants, "拒绝时不访问仓储")
		})
	}
}

func TestAccessKeyResolverWithoutMetrics(t *testing.T) {
	t.Parallel()
	e := newAppResolveEnv(t)
	r := e.resolver(nil)
	_, err := r.Resolve(t.Context(), appResolveAK)
	assert.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err), "Metrics 为 nil 时不记录")
	_, err = r.Resolve(e.apigw(), "ak2-x")
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)
}

func TestAccessKeyResolverMisses(t *testing.T) {
	t.Parallel()
	expired := appNow.Add(-time.Second)
	disabledOwner := appUser(appOwnerID, userDeptA)
	disabledOwner.State = biz.UserDisabled
	cases := []struct {
		name  string
		ak    string
		setup func(e *appResolveEnv)
	}{
		{name: "前缀不是 ak1", ak: "ak2-" + appResolveAK[4:]},
		{name: "通过 proto pattern 但不是 AK 格式", ak: "not_an.access-key"},
		{name: "空串", ak: ""},
		{name: "租户不存在", setup: func(e *appResolveEnv) {
			e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
		}},
		{
			name: "平台租户（固定 ID）",
			ak:   biz.FormatAccessKeyID(biz.PlatformTenantID, [16]byte{1}),
			setup: func(e *appResolveEnv) {
				e.expectTenant(appResolveTenant(func(t *biz.Tenant) { t.ID = biz.PlatformTenantID }))
			},
		},
		{name: "平台租户（IsPlatform）", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(func(t *biz.Tenant) { t.IsPlatform = true }))
		}},
		{name: "租户已停用", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(func(t *biz.Tenant) { t.State = biz.TenantDisabled }))
		}},
		{name: "套餐不含 open_api", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(func(t *biz.Tenant) { t.PlanCode = "basic" }))
		}},
		{name: "功能覆盖关闭 open_api", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(func(t *biz.Tenant) {
				t.FeatureOverrides = map[string]bool{biz.FeatureOpenAPI: false}
			}))
		}},
		{name: "密钥不存在", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.keys.EXPECT().GetAccessKeyByAKID(gomock.Any(), tenantA, appResolveAK).Return(nil, biz.ErrAccessKeyNotFound)
		}},
		{name: "密钥已过期", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.expectKey(appResolveKey(&expired))
		}},
		{name: "过期时间恰为 now", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.expectKey(appResolveKey(timeAt(appNow)))
		}},
		{name: "应用不存在", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.expectKey(appResolveKey(nil))
			e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockNone).
				Return(nil, biz.ErrAppNotFound.WithMetadata("app_id", appID.String()))
		}},
		{name: "应用已禁用", setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.expectKey(appResolveKey(nil))
			e.expectApp(appWith(appApp(), func(a *biz.App) { a.State = biz.AppStateDisabled }))
		}},
		{name: "负责人已删除", setup: func(e *appResolveEnv) {
			e.expectUpToApp()
			e.expectState([]*biz.Role{lowRole()}, nil)
		}},
		{name: "负责人不是 active", setup: func(e *appResolveEnv) {
			e.expectUpToApp()
			e.expectState([]*biz.Role{lowRole()}, disabledOwner)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newAppResolveEnv(t)
			if c.setup != nil {
				c.setup(e)
			}
			ak := appResolveAK
			if c.ak != "" || c.setup == nil {
				ak = c.ak
			}
			e.metrics.EXPECT().AccessKeyResolved("not_found")
			_, err := e.r.Resolve(e.apigw(), ak)
			require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)
			assert.Equal(t, "ACCESS_KEY_NOT_FOUND", errorx.ReasonOf(err))
			assert.Empty(t, errorx.From(err).Metadata(), "未命中不带 metadata")
			if c.setup == nil {
				assert.Empty(t, e.tx.tenants, "AK 格式错误时不开启快照")
			}
		})
	}
}

func TestAccessKeyResolverPassesErrorsThrough(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	customRole := userRole(appRoleLow, biz.DataScopeCustom, "device:*:read")
	customRole.CustomDepartmentIDs = []uuid.UUID{userDeptB}
	cases := []struct {
		name  string
		want  error
		setup func(e *appResolveEnv)
	}{
		{name: "读取租户失败", want: boom, setup: func(e *appResolveEnv) {
			e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(nil, boom)
		}},
		{name: "读取密钥失败", want: boom, setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.keys.EXPECT().GetAccessKeyByAKID(gomock.Any(), tenantA, appResolveAK).Return(nil, boom)
		}},
		{name: "读取应用失败", want: boom, setup: func(e *appResolveEnv) {
			e.expectTenant(appResolveTenant(nil))
			e.expectKey(appResolveKey(nil))
			e.apps.EXPECT().GetApp(gomock.Any(), tenantA, appID, biz.LockNone).Return(nil, boom)
		}},
		{name: "SubjectRoles 透出 ROLE_NOT_FOUND", want: biz.ErrRoleNotFound, setup: func(e *appResolveEnv) {
			e.expectUpToApp()
			e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).Return(nil, biz.ErrRoleNotFound)
		}},
		{name: "读取负责人失败", want: boom, setup: func(e *appResolveEnv) {
			e.expectUpToApp()
			e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).Return([]*biz.Role{lowRole()}, nil)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).Return(nil, boom)
		}},
		{name: "读取自定义部门失败", want: boom, setup: func(e *appResolveEnv) {
			e.expectUpToApp()
			e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectApp, appID).
				Return([]*biz.Role{customRole}, nil)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, appOwnerID, biz.LockNone).
				Return(appUser(appOwnerID, uuid.Nil), nil)
			e.deps.EXPECT().GetDepartments(gomock.Any(), tenantA, []uuid.UUID{userDeptB}, biz.LockNone).Return(nil, boom)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newAppResolveEnv(t)
			c.setup(e)
			_, err := e.r.Resolve(e.apigw(), appResolveAK)
			require.ErrorIs(t, err, c.want)
			assert.NotErrorIs(t, err, biz.ErrAccessKeyNotFound, "不改写为未命中")
		})
	}
}

func TestAccessKeyResolverOpenSecretFails(t *testing.T) {
	t.Parallel()
	e := newAppResolveEnv(t)
	boom := errorx.Unavailable(errorx.ReasonUnavailable, "KMS 不可用")
	e.expectUpToApp()
	e.expectState([]*biz.Role{lowRole()}, appUser(appOwnerID, userDeptA))
	e.expectOpen(boom)
	_, err := e.r.Resolve(e.apigw(), appResolveAK)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, boom.Error(), err.Error(), "原样返回，不重复包装")
	assert.NotErrorIs(t, err, biz.ErrAccessKeyNotFound, "解密失败不伪装为未命中")
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
}

func TestAccessKeyResolverFound(t *testing.T) {
	t.Parallel()
	expire := appNow.Add(time.Hour)
	role := func(code string, scope biz.DataScope, custom ...uuid.UUID) *biz.Role {
		r := userRole(uuid.New(), scope, "device:*:read")
		r.Code, r.CustomDepartmentIDs = code, custom
		return r
	}
	deptC := &biz.Department{
		ID: appResolveDeptC, TenantID: tenantA, Path: biz.ChildDepartmentPath(appDept(userDeptA).Path, appResolveDeptC),
		Depth: 2,
	}
	cases := []struct {
		name      string
		tenant    func(*biz.Tenant)
		app       func(*biz.App)
		roles     []*biz.Role
		ownerDept uuid.UUID
		custom    []*biz.Department
		expire    *time.Time
		scopes    []string
		codes     []string
		want      biz.ComposedScope
		truncated int
	}{
		{
			name:  "未收窄时 scopes 为 *，角色编码升序",
			roles: []*biz.Role{role("zeta", biz.DataScopeSelf), role("alpha", biz.DataScopeAll)}, ownerDept: userDeptA,
			scopes: []string{"*"}, codes: []string{"alpha", "zeta"}, want: biz.ComposedScope{Scope: biz.DataScopeAll},
		},
		{
			name:  "scopes 原样，本部门及下级按负责人部门，过期时间透出",
			app:   func(a *biz.App) { a.Scopes = []string{"device:thing:read", "device:x:read"} },
			roles: []*biz.Role{role("ops", biz.DataScopeDepartmentAndBelow)}, ownerDept: userDeptA, expire: &expire,
			scopes: []string{"device:thing:read", "device:x:read"}, codes: []string{"ops"},
			want: biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{userDeptA}},
		},
		{
			name: "自定义部门参与合成",
			roles: []*biz.Role{
				role("c", biz.DataScopeCustom, userDeptB), role("d", biz.DataScopeDepartment),
			},
			ownerDept: userDeptA, custom: []*biz.Department{appDept(userDeptB)},
			scopes: []string{"*"}, codes: []string{"c", "d"},
			want: biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{userDeptA, userDeptB}},
		},
		{
			name: "子树外的自定义部门被收窄并计数",
			roles: []*biz.Role{
				role("below", biz.DataScopeDepartmentAndBelow), role("c", biz.DataScopeCustom, userDeptB, appResolveDeptC),
			},
			ownerDept: userDeptA, custom: []*biz.Department{appDept(userDeptB), deptC},
			scopes: []string{"*"}, codes: []string{"below", "c"},
			want: biz.ComposedScope{
				Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{userDeptA}, Truncated: true,
			},
			truncated: 1,
		},
		{
			name:   "负责人没有部门时部门类不贡献部门",
			roles:  []*biz.Role{role("d", biz.DataScopeDepartment), role("s", biz.DataScopeSelf)},
			scopes: []string{"*"}, codes: []string{"d", "s"}, want: biz.ComposedScope{Scope: biz.DataScopeDepartment},
		},
		{
			name:   "预留功能未打开平台开关不影响 open_api",
			tenant: func(t *biz.Tenant) { t.FeatureOverrides = map[string]bool{"totp": true} },
			roles:  []*biz.Role{role("a", biz.DataScopeAll)}, scopes: []string{"*"}, codes: []string{"a"},
			want: biz.ComposedScope{Scope: biz.DataScopeAll},
		},
		{
			name: "basic 套餐经功能覆盖开通 open_api",
			tenant: func(t *biz.Tenant) {
				t.PlanCode, t.FeatureOverrides = "basic", map[string]bool{biz.FeatureOpenAPI: true}
			},
			roles: []*biz.Role{role("a", biz.DataScopeAll)}, scopes: []string{"*"}, codes: []string{"a"},
			want: biz.ComposedScope{Scope: biz.DataScopeAll},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newAppResolveEnv(t)
			a := appApp()
			a.RateLimit = &biz.AppRateLimit{RPS: 10, Burst: 20}
			if c.app != nil {
				c.app(a)
			}
			e.expectTenant(appResolveTenant(c.tenant))
			e.expectKey(appResolveKey(c.expire))
			e.expectApp(a)
			e.expectState(c.roles, appUser(appOwnerID, c.ownerDept), c.custom...)
			e.expectOpen(nil)
			e.metrics.EXPECT().AccessKeyResolved("found")
			got, err := e.r.Resolve(e.apigw(), appResolveAK)
			require.NoError(t, err)
			assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants, "在 AK 所属租户的快照中读取")
			assert.Equal(t, tenantA, got.TenantID)
			assert.Equal(t, a, got.App)
			assert.Equal(t, appResolveSecret, got.Secret)
			assert.Equal(t, c.codes, got.RoleCodes)
			assert.Equal(t, c.scopes, got.Scopes)
			assert.Equal(t, c.want, got.Scope)
			assert.Equal(t, c.expire, got.ExpireAt)
			assert.Equal(t, c.truncated, e.trunc.n, "收窄次数")
		})
	}
}
