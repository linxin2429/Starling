package biz_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

// treeExpander 按测试部门树展开子树，并记录调用次数（验证惰性计算与缓存）。
type treeExpander struct {
	deps  map[uuid.UUID]*biz.Department
	calls int
	err   error
}

func (e *treeExpander) ExpandSubtrees(_ context.Context, _ uuid.UUID, ids []uuid.UUID, _ int) ([]uuid.UUID, error) {
	e.calls++
	if e.err != nil {
		return nil, e.err
	}
	var out []uuid.UUID
	for _, id := range ids {
		root, ok := e.deps[id]
		if !ok {
			continue
		}
		for _, d := range e.deps {
			if root.Contains(d) {
				out = append(out, d.ID)
			}
		}
	}
	return out, nil
}

// grantEnv 是可授予性测试的公共环境：真实平台目录 + 测试部门树。
type grantEnv struct {
	t       *testing.T
	cat     *biz.Catalog
	g       *biz.GrantChecker
	tree    orgTree
	callerU uuid.UUID
}

func newGrantEnv(t *testing.T) *grantEnv {
	t.Helper()
	cat, err := catalog.Load()
	require.NoError(t, err)
	return &grantEnv{t: t, cat: cat, g: biz.NewGrantChecker(cat), tree: newOrgTree(), callerU: uuid.New()}
}

// template 返回引用模板的内置角色。
func (e *grantEnv) template(code string) *biz.Role {
	e.t.Helper()
	tpl, ok := e.cat.Template(code)
	require.True(e.t, ok, code)
	return &biz.Role{
		ID: uuid.New(), TenantID: tenantA, Code: code, TemplateCode: code, DataScope: tpl.DataScope,
		Permissions: tpl.Permissions,
	}
}

// caller 构造调用方：ds / orgs 来自令牌，perms 为有效权限。
func (e *grantEnv) caller(ds principal.DataScope, orgs []uuid.UUID, perms ...string) (*biz.Caller, *treeExpander) {
	e.t.Helper()
	exp := &treeExpander{deps: e.tree.all()}
	p := &principal.Principal{Type: principal.TypeUser, ID: e.callerU.String(), TenantID: tenantA.String(), DataScope: ds}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	c, err := biz.NewCaller(p, perms, exp)
	require.NoError(e.t, err)
	return c, exp
}

func (e *grantEnv) templateCaller(code string, ds principal.DataScope, orgs ...uuid.UUID) *biz.Caller {
	e.t.Helper()
	c, _ := e.caller(ds, orgs, e.template(code).Permissions...)
	return c
}

func (e *grantEnv) padm() *biz.Caller {
	e.t.Helper()
	c, err := biz.NewCaller(&principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenantA.String(),
		HomeTenantID: biz.PlatformTenantID.String(), PlatformAdmin: true, OrgIDs: []string{"ignored"},
	}, nil, nil)
	require.NoError(e.t, err)
	return c
}

// deptAdminPerms 覆盖第 9 版 tenant_viewer，不覆盖安全策略。设备通配同时覆盖自定义角色用例中的 device:*:read。
var deptAdminPerms = []string{
	"connector:deviceSession:read", "command:command:read", "data:property:read", "data:eventLog:read", "data:statusLog:read",
	"pki:deviceCertificate:read", "pki:tenantCa:read", "command:job:read",
	"ota:package:read", "ota:deviceModule:read", "ota:signingKey:read",
	"data:jobLog:read", "data:otaLog:read", "data:usage:read", "data:statistics:read", "data:dashboard:read",
	"iam:user:*", "iam:department:*", "iam:role:*", "iam:menu:read", "device:*:*",
	"product:product:read", "product:thingModel:read", "product:topicClass:read", "product:script:read",
	"product:category:read",
}

// iamOnlyAdminPerms 是只含 iam 权限的自定义管理角色：内置模板追加业务模块权限后不再覆盖 tenant_viewer。
var iamOnlyAdminPerms = []string{"iam:user:*", "iam:department:*", "iam:role:*", "iam:menu:read"}

// noDeviceAdminPerms 是补齐了 product 权限、但没有 device 权限的自定义管理角色：版本 3 的 tenant_viewer 追加 device
// 读权限后不再被它覆盖。
var noDeviceAdminPerms = []string{
	"iam:user:*", "iam:department:*", "iam:role:*", "iam:menu:read",
	"product:product:read", "product:thingModel:read", "product:topicClass:read", "product:script:read",
	"product:category:read",
}

// noDeviceTenantAdminPerms 是 tenant_admin 除 device 与证书之外的全部权限：版本 3 的 tenant_admin 追加 device 权限后
// 不再被它覆盖。
var noDeviceTenantAdminPerms = []string{
	"iam:user:*", "iam:department:*", "iam:role:*", "iam:app:*", "iam:accessKey:*", "iam:session:*",
	"iam:menu:read", "iam:securityPolicy:read",
	"product:product:*", "product:thingModel:*", "product:topicClass:*", "product:script:*", "product:category:read",
}

// noPKIAdminPerms 模拟读写全部产品与设备、尚未授权设备证书的自定义管理员。
var noPKIAdminPerms = []string{
	"iam:user:*", "iam:department:*", "iam:role:*", "iam:app:*", "iam:accessKey:*", "iam:session:*",
	"iam:menu:read", "iam:securityPolicy:read",
	"product:product:*", "product:thingModel:*", "product:topicClass:*", "product:script:*", "product:category:read",
	"device:device:*", "device:deviceGroup:*", "device:deviceImportTask:*", "device:deviceExportTask:*",
}

// noScriptAdminPerms 是目录版本 4 的 tenant_admin 全部权限：版本 5 的内置模板追加解析脚本权限后不再被它覆盖。
var noScriptAdminPerms = []string{
	"iam:user:*", "iam:department:*", "iam:role:*", "iam:app:*", "iam:accessKey:*", "iam:session:*",
	"iam:menu:read", "iam:securityPolicy:read",
	"product:product:*", "product:thingModel:*", "product:topicClass:*", "product:category:read",
	"device:device:*", "device:deviceGroup:*", "device:deviceImportTask:*", "device:deviceExportTask:*",
	"pki:deviceCertificate:*",
}

// notGrantableKeys 是 errors.proto 中 PERMISSION_NOT_GRANTABLE 注释列出的 metadata 键（ERR-12）。
var notGrantableKeys = []string{"check", "permission", "department", "user_id", "app_id"}

// assertNotGrantable 断言错误为 PERMISSION_NOT_GRANTABLE、metadata 包含 kv 且只含 proto 注释列出的键。
func assertNotGrantable(t *testing.T, err error, kv ...string) {
	t.Helper()
	require.ErrorIs(t, err, biz.ErrPermissionNotGrantable)
	md := errorx.From(err).Metadata()
	for k := range md {
		assert.Contains(t, notGrantableKeys, k, "metadata 键未在 errors.proto 中登记")
	}
	for i := 0; i+1 < len(kv); i += 2 {
		assert.Equal(t, kv[i+1], md[kv[i]], kv[i])
	}
}

func TestNewCaller(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	valid := func() *principal.Principal {
		return &principal.Principal{Type: principal.TypeUser, ID: id.String(), TenantID: tenantA.String()}
	}
	cases := map[string]struct {
		mutate func(p *principal.Principal)
		perms  []string
		code   errorx.Code
	}{
		"服务主体":   {mutate: func(p *principal.Principal) { p.Type = principal.TypeService }, code: errorx.CodePermissionDenied},
		"缺少租户":   {mutate: func(p *principal.Principal) { p.TenantID = "" }, code: errorx.CodePermissionDenied},
		"ID 非法":  {mutate: func(p *principal.Principal) { p.ID = "x" }},
		"部门非法":   {mutate: func(p *principal.Principal) { p.OrgIDs = []string{"x"} }},
		"有效权限非法": {perms: []string{"bad"}},
	}
	for name, c := range cases {
		p := valid()
		if c.mutate != nil {
			c.mutate(p)
		}
		_, err := biz.NewCaller(p, c.perms, nil)
		require.Error(t, err, name)
		if c.code != 0 {
			assert.Equal(t, c.code, errorx.CodeOf(err), name)
		}
	}
	_, err := biz.NewCaller(nil, nil, nil)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))

	d1, d2 := deptID(2), deptID(1)
	p := valid()
	p.DataScope, p.OrgIDs = principal.ScopeCustom, []string{d1.String(), d2.String(), d1.String()}
	c, err := biz.NewCaller(p, []string{"iam:user:read"}, nil)
	require.NoError(t, err)
	assert.Equal(t, tenantA, c.TenantID())
	assert.Equal(t, id, c.ID())
	assert.Equal(t, principal.TypeUser, c.Type())
	assert.True(t, c.IsUser(id))
	assert.False(t, c.IsUser(uuid.New()))
	assert.False(t, c.IsPlatformAdmin())
	assert.Equal(t, "user:"+id.String(), c.CreatedBy())
	assert.Equal(t, biz.DataScopeCustom, c.DataScope())
	assert.Equal(t, []uuid.UUID{d2, d1}, c.Orgs(), "去重并升序")
	assert.True(t, c.Permissions().AllowsCode("iam:user:read"))

	app := valid()
	app.Type, app.PlatformAdmin = principal.TypeApp, true
	c, err = biz.NewCaller(app, nil, nil)
	require.NoError(t, err)
	assert.False(t, c.IsPlatformAdmin(), "padm 只对用户主体有效")
	assert.False(t, c.IsUser(id), "应用不是用户")
	assert.Equal(t, "app:"+id.String(), c.CreatedBy())

	e := newGrantEnv(t)
	padm := e.padm()
	assert.True(t, padm.IsPlatformAdmin())
	assert.Equal(t, biz.DataScopeAll, padm.DataScope(), "padm 一律视为 ALL")
	assert.Empty(t, padm.Orgs())
}

func TestCallerVisibility(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	tr := e.tree
	mine := newDept(deptID(20), tr.X)
	mine.CreatedBy = "user:" + e.callerU.String()
	type want struct {
		r, a, a1, b, mine bool
		userA1, userNone  bool
		userMine          bool
		scope             biz.OrgScope
	}
	cases := []struct {
		name string
		ds   principal.DataScope
		orgs []uuid.UUID
		want want
	}{
		{"ALL", principal.ScopeAll, nil, want{true, true, true, true, true, true, true, true, biz.OrgScope{All: true}}},
		{"本部门及下级", principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, want{
			a: true, a1: true, userA1: true, scope: biz.OrgScope{SubtreeRoots: []uuid.UUID{tr.A.ID}},
		}},
		{"本部门", principal.ScopeOrg, []uuid.UUID{tr.A.ID}, want{
			a: true, scope: biz.OrgScope{Departments: []uuid.UUID{tr.A.ID}},
		}},
		{"自定义", principal.ScopeCustom, []uuid.UUID{tr.B.ID, tr.A1.ID}, want{
			a1: true, b: true, userA1: true, scope: biz.OrgScope{Departments: []uuid.UUID{tr.A1.ID, tr.B.ID}},
		}},
		{"仅本人", principal.ScopeSelf, nil, want{
			mine: true, userMine: true, scope: biz.OrgScope{CreatedBy: "user:" + e.callerU.String()},
		}},
		{"未指定", principal.ScopeUnspecified, []uuid.UUID{tr.A.ID}, want{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			caller, exp := e.caller(c.ds, c.orgs)
			ctx := context.Background()
			assert.Equal(t, c.want.scope, caller.OrgScope())
			for _, d := range []struct {
				dep  *biz.Department
				want bool
			}{{tr.R, c.want.r}, {tr.A, c.want.a}, {tr.A1, c.want.a1}, {tr.B, c.want.b}, {mine, c.want.mine}} {
				assert.Equal(t, d.want, caller.SeesDepartment(d.dep), d.dep.ID)
				if d.dep != mine {
					ok, err := caller.SeesDepartmentID(ctx, d.dep.ID)
					require.NoError(t, err)
					assert.Equal(t, d.want, ok, d.dep.ID)
				}
			}
			assert.False(t, caller.SeesDepartment(nil))
			for _, u := range []struct {
				user *biz.User
				want bool
			}{
				{&biz.User{ID: uuid.New(), DepartmentID: tr.A1.ID, CreatedBy: "user:other"}, c.want.userA1},
				{&biz.User{ID: uuid.New(), CreatedBy: "user:other"}, c.want.userNone},
				{&biz.User{ID: uuid.New(), CreatedBy: "user:" + e.callerU.String()}, c.want.userMine},
			} {
				ok, err := caller.SeesUser(ctx, u.user)
				require.NoError(t, err)
				assert.Equal(t, u.want, ok)
			}
			if c.ds == principal.ScopeOrgAndBelow {
				assert.Equal(t, 1, exp.calls, "可见部门集合只展开一次")
			} else {
				assert.Zero(t, exp.calls, "非本部门及下级不需要展开")
			}
		})
	}
}

func TestCallerExpandErrors(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	c, exp := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{e.tree.A.ID})
	exp.err = errors.New("boom")
	_, err := c.SeesDepartmentID(context.Background(), e.tree.A.ID)
	require.ErrorIs(t, err, exp.err)
	_, err = c.SeesUser(context.Background(), &biz.User{DepartmentID: e.tree.A.ID})
	require.ErrorIs(t, err, exp.err)

	p := &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenantA.String(), DataScope: principal.ScopeOrgAndBelow,
		OrgIDs: []string{e.tree.A.ID.String()},
	}
	noExp, err := biz.NewCaller(p, nil, nil)
	require.NoError(t, err)
	_, err = noExp.SeesDepartmentID(context.Background(), e.tree.A.ID)
	require.Error(t, err, "缺少展开依赖时报错而不是当作不可见")
	assert.True(t, noExp.SeesDepartment(e.tree.A1), "按路径判断不需要展开")
	assert.False(t, noExp.SeesDepartment(&biz.Department{ID: e.tree.A.ID, Path: "bad"}), "路径非法视为不可见")
}

func TestCheckPermissions(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	admin := e.templateCaller(biz.TemplateTenantAdmin, principal.ScopeAll)
	padm := e.padm()
	operator, err := biz.NewCaller(&principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: biz.PlatformTenantID.String(),
		DataScope: principal.ScopeAll,
	}, e.template("platform_operator").Permissions, nil)
	require.NoError(t, err)
	cases := []struct {
		name   string
		caller *biz.Caller
		perms  []string
		want   error
		bad    string
	}{
		{"被覆盖的精确权限", admin, []string{"iam:user:read", "iam:role:create"}, nil, ""},
		{"通配被通配覆盖", admin, []string{"iam:user:*"}, nil, ""},
		{
			"越权权限", admin,
			[]string{"iam:user:read", "iam:securityPolicy:update"},
			biz.ErrPermissionNotGrantable,
			"iam:securityPolicy:update",
		},
		{"更宽的通配", admin, []string{"iam:*:read"}, biz.ErrPermissionNotGrantable, "iam:*:read"},
		{"模式非法", admin, []string{"iam:user"}, biz.ErrPermissionInvalid, "iam:user"},
		{
			"普通租户不得授予平台专用权限（padm 也不例外）", padm,
			[]string{"iam:tenant:read"},
			biz.ErrPermissionNotGrantable, "iam:tenant:read",
		},
		{"普通租户不得授予全局通配 *", padm, []string{"*"}, biz.ErrPermissionNotGrantable, "*"},
		{"普通租户不得授予全局通配 *:*:*", padm, []string{"*:*:*"}, biz.ErrPermissionNotGrantable, "*:*:*"},
		{"padm 豁免覆盖判定", padm, []string{"device:*:*", "iam:securityPolicy:update"}, nil, ""},
		{"平台租户可授予平台专用权限", operator, []string{"iam:tenant:read", "iam:plan:read"}, nil, ""},
		{"平台租户仍受覆盖约束", operator, []string{"*"}, biz.ErrPermissionNotGrantable, "*"},
	}
	for _, c := range cases {
		err := e.g.CheckPermissions(c.caller, c.perms)
		if c.want == nil {
			require.NoError(t, err, c.name)
			continue
		}
		require.ErrorIs(t, err, c.want, c.name)
		assert.Equal(t, c.bad, errorx.From(err).Metadata()["permission"], c.name)
		if errors.Is(c.want, biz.ErrPermissionNotGrantable) {
			assert.Equal(t, biz.GrantCheckPermission, errorx.From(err).Metadata()["check"], c.name)
		}
	}
}

func TestCheckRoleDataScope(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	tr := e.tree
	ctx := context.Background()
	admin := e.templateCaller(biz.TemplateTenantAdmin, principal.ScopeAll)
	below, _ := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	org, _ := e.caller(principal.ScopeOrg, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	self, _ := e.caller(principal.ScopeSelf, nil, deptAdminPerms...)
	cases := []struct {
		name     string
		caller   *biz.Caller
		scope    biz.DataScope
		custom   []uuid.UUID
		grantees []uuid.UUID
		dept     string // 期望错误的 department；"-" 表示期望成功
	}{
		{"ALL 调用方可授予 ALL", admin, biz.DataScopeAll, nil, nil, "-"},
		{"ALL 调用方可授予任意自定义部门", admin, biz.DataScopeCustom, []uuid.UUID{tr.B.ID, tr.X.ID}, nil, "-"},
		{"数据范围更宽", below, biz.DataScopeAll, nil, nil, ""},
		{"新角色的本部门类只比较宽窄", below, biz.DataScopeDepartmentAndBelow, nil, nil, "-"},
		{"本部门及下级可授予本部门", below, biz.DataScopeDepartment, nil, nil, "-"},
		{"自定义部门在子树内", below, biz.DataScopeCustom, []uuid.UUID{tr.A.ID, tr.A1.ID}, nil, "-"},
		{"自定义部门不可见", below, biz.DataScopeCustom, []uuid.UUID{tr.A1.ID, tr.B.ID}, nil, tr.B.ID.String()},
		{"本部门不能授予本部门及下级", org, biz.DataScopeDepartmentAndBelow, nil, nil, ""},
		{"本部门可授予自定义的本部门", org, biz.DataScopeCustom, []uuid.UUID{tr.A.ID}, nil, "-"},
		{"本部门不能授予下级部门", org, biz.DataScopeCustom, []uuid.UUID{tr.A1.ID}, nil, tr.A1.ID.String()},
		{"仅本人不能授予部门类", self, biz.DataScopeDepartment, nil, nil, ""},
		{"SELF 总是可授予", self, biz.DataScopeSelf, nil, []uuid.UUID{tr.B.ID}, "-"},
		{"padm 豁免", e.padm(), biz.DataScopeCustom, []uuid.UUID{tr.X.ID}, []uuid.UUID{tr.X.ID}, "-"},
		{
			"已绑定角色改为本部门类：被授予者部门都可见", below, biz.DataScopeDepartmentAndBelow, nil,
			[]uuid.UUID{tr.A.ID, tr.A1.ID, uuid.Nil},
			"-",
		},
		{
			"已绑定角色改为本部门类：被授予者部门不可见", below, biz.DataScopeDepartmentAndBelow, nil,
			[]uuid.UUID{tr.A1.ID, tr.B.ID},
			tr.B.ID.String(),
		},
		{
			"已绑定角色改为本部门：被授予者部门不可见", org, biz.DataScopeDepartment, nil,
			[]uuid.UUID{tr.A1.ID},
			tr.A1.ID.String(),
		},
		{
			"自定义范围不看被授予者部门", below, biz.DataScopeCustom,
			[]uuid.UUID{tr.A1.ID},
			[]uuid.UUID{tr.B.ID},
			"-",
		},
	}
	for _, c := range cases {
		err := e.g.CheckRoleDataScope(ctx, c.caller, c.scope, c.custom, c.grantees)
		if c.dept == "-" {
			require.NoError(t, err, c.name)
			continue
		}
		assertNotGrantable(t, err, "check", biz.GrantCheckDataScope, "department", c.dept)
	}
}

func TestCheckAssignRoles(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	tr := e.tree
	ctx := context.Background()
	admin := e.templateCaller(biz.TemplateTenantAdmin, principal.ScopeAll)
	below, _ := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	// iamOnly 模拟目录版本 2 之前创建、没有补 product 权限的自定义管理角色。
	iamOnly, _ := e.caller(principal.ScopeAll, nil, iamOnlyAdminPerms...)
	// noDevice 模拟补了 product 但没有补 device 权限的自定义管理角色。
	noDevice, _ := e.caller(principal.ScopeAll, nil, noDeviceAdminPerms...)
	noPKI, _ := e.caller(principal.ScopeAll, nil, noPKIAdminPerms...)
	// noScript 模拟目录版本 5 之前创建、没有补解析脚本权限的自定义管理角色。
	noScript, _ := e.caller(principal.ScopeAll, nil, noScriptAdminPerms...)
	// noDeviceAdmin 持有 tenant_admin 除 device 与证书之外的全部权限，按模板注册顺序先因缺少 device 权限被拒。
	noDeviceAdmin, _ := e.caller(principal.ScopeAll, nil, noDeviceTenantAdminPerms...)
	viewer := e.template("tenant_viewer")
	custom := &biz.Role{
		ID: uuid.New(), Code: "dev_ops", DataScope: biz.DataScopeDepartment,
		Permissions: []string{"device:*:read"},
	}
	tampered := &biz.Role{
		ID: uuid.New(), Code: "tampered", DataScope: biz.DataScopeSelf,
		Permissions: []string{"iam:tenant:read"},
	}
	cases := []struct {
		name    string
		caller  *biz.Caller
		roles   []*biz.Role
		grantee uuid.UUID
		want    []string // nil 表示成功；否则为期望的 metadata 键值
	}{
		{"系统管理员分配只读用户", admin, []*biz.Role{viewer}, tr.B.ID, nil},
		{
			"系统管理员不能开通安全管理员", admin,
			[]*biz.Role{e.template(biz.TemplateTenantSecurityAdmin)},
			tr.A.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "iam:securityPolicy:*"},
		},
		{
			"系统管理员不能开通审计管理员", admin,
			[]*biz.Role{e.template(biz.TemplateTenantAuditor)},
			tr.A.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "iam:auditLog:read"},
		},
		{
			"platform_super_admin 不可分配（padm 也不例外）", e.padm(),
			[]*biz.Role{e.template(biz.TemplatePlatformSuperAdmin)},
			uuid.Nil,
			[]string{"check", biz.GrantCheckPermission, "permission", ""},
		},
		{"padm 代租户开通三员", e.padm(), []*biz.Role{
			e.template(biz.TemplateTenantSecurityAdmin), e.template(biz.TemplateTenantAuditor),
		}, uuid.Nil, nil},
		{
			"普通租户中的平台专用权限", admin,
			[]*biz.Role{tampered},
			uuid.Nil,
			[]string{"check", biz.GrantCheckPermission, "permission", "iam:tenant:read"},
		},
		{"被授予者部门在子树内", below, []*biz.Role{viewer, custom}, tr.A1.ID, nil},
		{
			"被授予者部门不可见", below,
			[]*biz.Role{custom},
			tr.B.ID,
			[]string{"check", biz.GrantCheckDataScope, "department", tr.B.ID.String()},
		},
		{"被授予者没有部门时部门类不贡献部门", below, []*biz.Role{viewer}, uuid.Nil, nil},
		{
			"未补业务模块权限的自定义管理角色不能分配只读用户", iamOnly,
			[]*biz.Role{viewer},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "product:product:read"},
		},
		{
			"未补 device 权限的自定义管理角色不能分配只读用户", noDevice,
			[]*biz.Role{viewer},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "device:device:read"},
		},
		{
			"未补 device 权限的自定义管理角色不能分配系统管理员", noDeviceAdmin,
			[]*biz.Role{e.template(biz.TemplateTenantAdmin)},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "device:device:*"},
		},
		{
			"自定义管理员缺少证书读权限不能分配只读用户", noPKI,
			[]*biz.Role{viewer},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "pki:deviceCertificate:read"},
		},
		{
			"自定义管理员缺少证书管理权限不能分配系统管理员", noPKI,
			[]*biz.Role{e.template(biz.TemplateTenantAdmin)},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "pki:deviceCertificate:*"},
		},
		{
			"自定义管理员缺少解析脚本读权限不能分配只读用户", noScript,
			[]*biz.Role{viewer},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "product:script:read"},
		},
		{
			"自定义管理员缺少解析脚本管理权限不能分配系统管理员", noScript,
			[]*biz.Role{e.template(biz.TemplateTenantAdmin)},
			tr.B.ID,
			[]string{"check", biz.GrantCheckPermission, "permission", "product:script:*"},
		},
		{
			"内置角色的权限更宽", below,
			[]*biz.Role{e.template(biz.TemplateTenantAdmin)},
			tr.A1.ID,
			[]string{"check", biz.GrantCheckPermission},
		},
	}
	for _, c := range cases {
		err := e.g.CheckAssignRoles(ctx, c.caller, c.roles, c.grantee)
		if c.want == nil {
			require.NoError(t, err, c.name)
			continue
		}
		assertNotGrantable(t, err, c.want...)
	}

	wide := &biz.Role{
		ID: uuid.New(), Code: "all_devices", DataScope: biz.DataScopeAll,
		Permissions: []string{"device:*:read"},
	}
	err := e.g.CheckAssignRoles(ctx, below, []*biz.Role{wide}, tr.A1.ID)
	assertNotGrantable(t, err, "check", biz.GrantCheckDataScope, "department", "")
	missing := &biz.Role{ID: uuid.New(), Code: "gone", TemplateCode: "gone", DataScope: biz.DataScopeSelf}
	assertNotGrantable(t, e.g.CheckAssignRoles(ctx, admin, []*biz.Role{missing}, uuid.Nil),
		"check", biz.GrantCheckPermission)
	broken := &biz.Role{ID: uuid.New(), Code: "broken", DataScope: biz.DataScopeSelf, Permissions: []string{"bad"}}
	err = e.g.CheckAssignRoles(ctx, admin, []*biz.Role{broken}, uuid.Nil)
	require.ErrorIs(t, err, biz.ErrPermissionInvalid)
	assert.Equal(t, map[string]string{"permission": "bad"}, errorx.From(err).Metadata())
}

func TestCheckAssignDataPlaneRoles(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	for _, tt := range []struct{ module, viewer, admin string }{
		{"connector", "connector:deviceSession:read", "connector:deviceSession:*"},
		{"command", "command:command:read", "command:command:*"},
		{"data", "data:property:read", "data:property:read"},
		{"ota", "ota:package:read", "ota:package:*"},
	} {
		t.Run(tt.module, func(t *testing.T) {
			// 自定义管理员只缺少指定模块的权限，按模板顺序返回第一个未覆盖的权限。
			perms := slices.DeleteFunc(slices.Clone(e.template(biz.TemplateTenantAdmin).Permissions), func(p string) bool {
				return strings.HasPrefix(p, tt.module+":")
			})
			caller, _ := e.caller(principal.ScopeAll, nil, perms...)
			for role, want := range map[string]string{"tenant_viewer": tt.viewer, biz.TemplateTenantAdmin: tt.admin} {
				err := e.g.CheckAssignRoles(t.Context(), caller, []*biz.Role{e.template(role)}, e.tree.B.ID)
				assertNotGrantable(t, err, "check", biz.GrantCheckPermission, "permission", want)
			}
		})
	}
}

func TestCheckManageUser(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	tr := e.tree
	ctx := context.Background()
	admin := e.templateCaller(biz.TemplateTenantAdmin, principal.ScopeAll)
	security := e.templateCaller(biz.TemplateTenantSecurityAdmin, principal.ScopeAll)
	below, _ := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	iamOnly, _ := e.caller(principal.ScopeAll, nil, iamOnlyAdminPerms...)
	noDevice, _ := e.caller(principal.ScopeAll, nil, noDeviceAdminPerms...)
	noPKI, _ := e.caller(principal.ScopeAll, nil, noPKIAdminPerms...)
	user := func(dept uuid.UUID) *biz.User {
		return &biz.User{ID: uuid.New(), DepartmentID: dept, State: biz.UserActive}
	}
	roles := func(codes ...string) []*biz.Role {
		out := make([]*biz.Role, 0, len(codes))
		for _, c := range codes {
			out = append(out, e.template(c))
		}
		return out
	}
	cases := []struct {
		name   string
		caller *biz.Caller
		target *biz.User
		roles  []*biz.Role
		mode   biz.ManageMode
		want   error
	}{
		{"系统管理员管理只读用户", admin, user(tr.B.ID), roles("tenant_viewer"), biz.ManageFull, nil},
		{
			"系统管理员不能重置安全管理员", admin, user(tr.B.ID), roles(biz.TemplateTenantSecurityAdmin), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
		},
		{
			"系统管理员不能改动审计管理员", admin, user(tr.B.ID), roles(biz.TemplateTenantAuditor), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
		},
		{"系统管理员可解锁安全管理员", admin, user(tr.B.ID), roles(biz.TemplateTenantSecurityAdmin), biz.ManageScopeOnly, nil},
		{"安全管理员可应急下线系统管理员", security, user(tr.B.ID), roles(biz.TemplateTenantAdmin), biz.ManageScopeOnly, nil},
		{
			"安全管理员不能重置系统管理员", security, user(tr.B.ID), roles(biz.TemplateTenantAdmin), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
		},
		{"部门管理员管理子树内的只读用户", below, user(tr.A1.ID), roles("tenant_viewer"), biz.ManageFull, nil},
		{
			"未补业务模块权限的自定义管理角色不能重置只读用户", iamOnly, user(tr.B.ID), roles("tenant_viewer"), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
		},
		{"未补业务模块权限的自定义管理角色仍可解锁只读用户", iamOnly, user(tr.B.ID), roles("tenant_viewer"), biz.ManageScopeOnly, nil},
		{
			"未补 device 权限的自定义管理角色不能重置只读用户", noDevice, user(tr.B.ID), roles("tenant_viewer"), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
		},
		{"未补 device 权限的自定义管理角色仍可解锁只读用户", noDevice, user(tr.B.ID), roles("tenant_viewer"), biz.ManageScopeOnly, nil},
		{
			"未获证书权限的自定义管理员不能重置只读用户", noPKI, user(tr.B.ID), roles("tenant_viewer"), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
		},
		{"未获证书权限的自定义管理员仍能解锁只读用户", noPKI, user(tr.B.ID), roles("tenant_viewer"), biz.ManageScopeOnly, nil},
		{
			"部门管理员不能重置数据范围更宽的用户", below, user(tr.A1.ID),
			[]*biz.Role{{Code: "wide", DataScope: biz.DataScopeAll, Permissions: []string{"iam:user:read"}}},
			biz.ManageFull, biz.ErrPermissionNotGrantable,
		},
		{
			"部门管理员可解锁数据范围更宽的用户", below, user(tr.A1.ID),
			[]*biz.Role{{Code: "wide", DataScope: biz.DataScopeAll, Permissions: []string{"iam:user:read"}}},
			biz.ManageScopeOnly, nil,
		},
		{"子树外的用户不可见", below, user(tr.B.ID), nil, biz.ManageScopeOnly, biz.ErrUserNotFound},
		{"没有部门的用户只对 ALL 可见", below, user(uuid.Nil), nil, biz.ManageFull, biz.ErrUserNotFound},
		{"padm 可重置被攻破的系统管理员", e.padm(), user(uuid.Nil), roles(biz.TemplateTenantAdmin), biz.ManageFull, nil},
	}
	for _, c := range cases {
		err := e.g.CheckManageUser(ctx, c.caller, c.target, c.roles, c.mode)
		if c.want == nil {
			require.NoError(t, err, c.name)
			continue
		}
		require.ErrorIs(t, err, c.want, c.name)
		md := errorx.From(err).Metadata()
		assert.Equal(t, c.target.ID.String(), md["user_id"], c.name)
		if errors.Is(c.want, biz.ErrPermissionNotGrantable) {
			assert.Equal(t, biz.GrantCheckTarget, md["check"], c.name)
			for k := range md {
				assert.Contains(t, notGrantableKeys, k, c.name)
			}
		}
	}
	c, exp := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	exp.err = errors.New("boom")
	require.ErrorIs(t, e.g.CheckManageUser(ctx, c, user(tr.A.ID), nil, biz.ManageFull), exp.err)

	// 目标角色的自定义部门不可见：metadata 另带 department。
	target := user(tr.A1.ID)
	custom := []*biz.Role{{
		Code: "custom", DataScope: biz.DataScopeCustom, CustomDepartmentIDs: []uuid.UUID{tr.A1.ID, tr.B.ID},
		Permissions: []string{"iam:user:read"},
	}}
	assertNotGrantable(t, e.g.CheckManageUser(ctx, below, target, custom, biz.ManageFull),
		"check", biz.GrantCheckTarget, "user_id", target.ID.String(), "department", tr.B.ID.String())
}

// TestCheckManageUserPlatformSuperAdmin 覆盖越权矩阵：平台租户内持有 `*`/ALL 的非 padm 用户不能对平台超级管理员
// 执行全量管理操作（否则可重置其口令、借其身份获得 padm），应急解锁与下线不受影响，padm 不受限制。
func TestCheckManageUserPlatformSuperAdmin(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	ctx := context.Background()
	wildcard, _ := e.caller(principal.ScopeAll, nil, "*")
	target := &biz.User{ID: uuid.New(), State: biz.UserActive}
	psa := []*biz.Role{e.template(biz.TemplatePlatformSuperAdmin)}
	assertNotGrantable(t, e.g.CheckManageUser(ctx, wildcard, target, psa, biz.ManageFull),
		"check", biz.GrantCheckTarget, "user_id", target.ID.String())
	require.NoError(t, e.g.CheckManageUser(ctx, wildcard, target, psa, biz.ManageScopeOnly))
	require.NoError(t, e.g.CheckManageUser(ctx, e.padm(), target, psa, biz.ManageFull))
	// 对照：同一调用方可全量管理没有绑定平台超级管理员模板的 `*`/ALL 用户。
	peer := []*biz.Role{{Code: "full", DataScope: biz.DataScopeAll, Permissions: []string{"*"}}}
	require.NoError(t, e.g.CheckManageUser(ctx, wildcard, target, peer, biz.ManageFull))
}

func TestCheckUserProtected(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	admin := e.templateCaller(biz.TemplateTenantAdmin, principal.ScopeAll)
	adminRole, psa, viewer := e.template(biz.TemplateTenantAdmin), e.template(biz.TemplatePlatformSuperAdmin),
		e.template("tenant_viewer")
	self := &biz.User{ID: e.callerU, State: biz.UserActive}
	other := &biz.User{ID: uuid.New(), State: biz.UserActive}
	disabled := &biz.User{ID: uuid.New(), State: biz.UserDisabled}
	count := func(n int64) func() (int64, error) { return func() (int64, error) { return n, nil } }
	noCount := func() (int64, error) { t.Fatal("不需要统计有效系统管理员"); return 0, nil }
	cases := []struct {
		name      string
		caller    *biz.Caller
		action    biz.UserAction
		target    *biz.User
		cur, next []*biz.Role
		admins    func() (int64, error)
		protected bool
	}{
		{"不能禁用自己", admin, biz.UserActionDisable, self, nil, nil, noCount, true},
		{"不能启用自己", admin, biz.UserActionEnable, self, nil, nil, noCount, true},
		{"不能改自己的角色", admin, biz.UserActionAssignRoles, self, nil, nil, noCount, true},
		{"不能改自己的部门", admin, biz.UserActionChangeDepartment, self, nil, nil, noCount, true},
		{"启用他人", admin, biz.UserActionEnable, other, []*biz.Role{adminRole}, nil, noCount, false},
		{"调整他人部门", admin, biz.UserActionChangeDepartment, other, []*biz.Role{adminRole}, nil, noCount, false},
		{"平台超级管理员不能被禁用", e.padm(), biz.UserActionDisable, other, []*biz.Role{psa}, nil, noCount, true},
		{"平台超级管理员不能被删除", e.padm(), biz.UserActionDelete, other, []*biz.Role{psa}, nil, noCount, true},
		{
			"平台超级管理员的角色不能改动", e.padm(), biz.UserActionAssignRoles, other,
			[]*biz.Role{psa},
			[]*biz.Role{psa, viewer},
			noCount, true,
		},
		{"最后一个系统管理员不能被禁用", admin, biz.UserActionDisable, other, []*biz.Role{adminRole}, nil, count(1), true},
		{"最后一个系统管理员不能被删除", e.padm(), biz.UserActionDelete, other, []*biz.Role{adminRole}, nil, count(1), true},
		{"还有其他系统管理员时可以禁用", admin, biz.UserActionDisable, other, []*biz.Role{adminRole}, nil, count(2), false},
		{"已禁用的管理员不计入", admin, biz.UserActionDelete, disabled, []*biz.Role{adminRole}, nil, noCount, false},
		{
			"移除最后一个系统管理员的角色", admin, biz.UserActionAssignRoles, other,
			[]*biz.Role{adminRole},
			[]*biz.Role{viewer},
			count(1), true,
		},
		{
			"保留系统管理员角色", admin, biz.UserActionAssignRoles, other,
			[]*biz.Role{adminRole},
			[]*biz.Role{adminRole, viewer},
			noCount, false,
		},
		{"普通用户", admin, biz.UserActionDelete, other, []*biz.Role{viewer}, nil, noCount, false},
	}
	for _, c := range cases {
		err := biz.CheckUserProtected(c.caller, c.action, c.target, c.cur, c.next, c.admins)
		if !c.protected {
			require.NoError(t, err, c.name)
			continue
		}
		require.ErrorIs(t, err, biz.ErrUserProtected, c.name)
		assert.Equal(t, c.target.ID.String(), errorx.From(err).Metadata()["user_id"], c.name)
	}
	boom := errors.New("boom")
	err := biz.CheckUserProtected(admin, biz.UserActionDisable, other, []*biz.Role{adminRole}, nil,
		func() (int64, error) { return 0, boom })
	require.ErrorIs(t, err, boom)
}

func TestCheckManageApp(t *testing.T) {
	t.Parallel()
	e := newGrantEnv(t)
	tr := e.tree
	ctx := context.Background()
	admin := e.templateCaller(biz.TemplateTenantAdmin, principal.ScopeAll)
	below, _ := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	self, _ := e.caller(principal.ScopeSelf, nil, deptAdminPerms...)
	app := func(owner *biz.Department, scope biz.ComposedScope, perms ...string) biz.AppTarget {
		return biz.AppTarget{
			AppID: uuid.New(), CreatedBy: "user:other", Permissions: perms, Scope: scope,
			OwnerDepartment: owner,
		}
	}
	ownScope := func(d *biz.Department) biz.ComposedScope {
		return biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{d.ID}}
	}
	mineApp := app(nil, biz.ComposedScope{Scope: biz.DataScopeSelf}, "device:*:read")
	mineApp.CreatedBy = self.CreatedBy()
	cases := []struct {
		name   string
		caller *biz.Caller
		target biz.AppTarget
		mode   biz.ManageMode
		want   error
		kv     []string
	}{
		{"系统管理员管理应用", admin, app(tr.B, ownScope(tr.B), "iam:user:read"), biz.ManageFull, nil, nil},
		{"负责人部门不可见", below, app(tr.B, ownScope(tr.B)), biz.ManageScopeOnly, biz.ErrAppNotFound, nil},
		{
			"负责人没有部门", below, app(nil, biz.ComposedScope{Scope: biz.DataScopeDepartment}), biz.ManageScopeOnly,
			biz.ErrAppNotFound, nil,
		},
		{"子树内的应用", below, app(tr.A1, ownScope(tr.A1), "device:*:read", "iam:user:read"), biz.ManageFull, nil, nil},
		{
			"应用权限更宽", below, app(tr.A1, ownScope(tr.A1), "iam:securityPolicy:read"), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
			[]string{"check", biz.GrantCheckTarget, "permission", "iam:securityPolicy:read"},
		},
		{
			"应用数据范围更宽", below, app(tr.A1, biz.ComposedScope{Scope: biz.DataScopeAll}), biz.ManageFull,
			biz.ErrPermissionNotGrantable,
			[]string{"check", biz.GrantCheckTarget},
		},
		{"应用的自定义部门不可见", below, app(tr.A1, biz.ComposedScope{
			Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{tr.A1.ID, tr.B.ID},
		}), biz.ManageFull, biz.ErrPermissionNotGrantable, []string{"department", tr.B.ID.String()}},
		{
			"什么都看不到的应用数据范围", below, app(tr.A1, biz.ComposedScope{Scope: biz.DataScopeDepartment}),
			biz.ManageFull, nil, nil,
		},
		{
			"禁用应用只要求可见", below, app(tr.A1, biz.ComposedScope{Scope: biz.DataScopeAll}, "*"), biz.ManageScopeOnly,
			nil, nil,
		},
		{"仅本人可见自己创建的应用", self, mineApp, biz.ManageFull, nil, nil},
		{"仅本人看不到他人的应用", self, app(tr.A, ownScope(tr.A)), biz.ManageScopeOnly, biz.ErrAppNotFound, nil},
		{"padm 豁免", e.padm(), app(nil, biz.ComposedScope{Scope: biz.DataScopeAll}, "*"), biz.ManageFull, nil, nil},
	}
	for _, c := range cases {
		err := e.g.CheckManageApp(ctx, c.caller, c.target, c.mode)
		if c.want == nil {
			require.NoError(t, err, c.name)
			continue
		}
		require.ErrorIs(t, err, c.want, c.name)
		md := errorx.From(err).Metadata()
		assert.Equal(t, c.target.AppID.String(), md["app_id"], c.name)
		for i := 0; i+1 < len(c.kv); i += 2 {
			assert.Equal(t, c.kv[i+1], md[c.kv[i]], c.name)
		}
	}
	c, exp := e.caller(principal.ScopeOrgAndBelow, []uuid.UUID{tr.A.ID}, deptAdminPerms...)
	exp.err = errors.New("boom")
	err := e.g.CheckManageApp(ctx, c, app(tr.A, ownScope(tr.A)), biz.ManageFull)
	require.ErrorIs(t, err, exp.err)
}

func TestEffectiveAppPermissions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name          string
		roles, scopes []string
		want          []string
	}{
		{"未收窄", []string{"iam:user:*", "device:*:read", "iam:user:*"}, nil, []string{"device:*:read", "iam:user:*"}},
		{"scopes 为 *", []string{"iam:user:read"}, []string{"*"}, []string{"iam:user:read"}},
		{
			"逐对求交集",
			[]string{"iam:user:*", "device:*:read"},
			[]string{"iam:user:read", "device:device:*", "pki:*:*"},
			[]string{"device:device:read", "iam:user:read"},
		},
		{"角色为全部权限", []string{"*"}, []string{"device:*:read"}, []string{"device:*:read"}},
		{"没有交集", []string{"iam:user:read"}, []string{"device:*:*"}, []string{}},
	}
	for _, c := range cases {
		got, err := biz.EffectiveAppPermissions(c.roles, c.scopes)
		require.NoError(t, err, c.name)
		assert.Equal(t, c.want, got, c.name)
	}
	_, err := biz.EffectiveAppPermissions([]string{"bad"}, nil)
	require.Error(t, err)
	_, err = biz.EffectiveAppPermissions(nil, []string{"bad"})
	require.Error(t, err)
}

func TestDomainHelpers(t *testing.T) {
	t.Parallel()
	for code, want := range map[string]bool{
		"tenant_admin": true, "platform_x": true, "ops_admin": false, "tenantadmin": false,
	} {
		assert.Equal(t, want, biz.IsReservedRoleCode(code), code)
	}
	r := &biz.Role{
		Code: "r", TemplateCode: "", DataScope: biz.DataScopeCustom, Permissions: []string{"a:b:c"},
		CustomDepartmentIDs: []uuid.UUID{deptID(1)},
	}
	assert.False(t, r.Builtin())
	assert.Equal(t, biz.RoleScope{Scope: biz.DataScopeCustom, Departments: []uuid.UUID{deptID(1)}}, r.ScopeSpec())
	r2 := r.Clone()
	r2.Permissions[0], r2.CustomDepartmentIDs[0] = "x:y:z", deptID(2)
	assert.Equal(t, "a:b:c", r.Permissions[0], "Clone 为深拷贝")
	assert.Equal(t, deptID(1), r.CustomDepartmentIDs[0])
	r.DataScope = biz.DataScopeDepartment
	assert.Empty(t, r.ScopeSpec().Departments, "非自定义数据范围不带部门")
	assert.True(t, biz.HasTemplate([]*biz.Role{{TemplateCode: "tenant_admin"}}, biz.TemplateTenantAdmin))
	assert.False(t, biz.HasTemplate(nil, biz.TemplateTenantAdmin))
	assert.True(t, (&biz.Role{TemplateCode: "x"}).Builtin())

	u := &biz.User{State: biz.UserActive, PII: biz.SealedPII{EmailCipher: []byte{1}}, PasswordHistory: []string{"h"}}
	assert.True(t, u.Active())
	assert.False(t, u.PII.Empty())
	assert.True(t, biz.SealedPII{}.Empty())
	u2 := u.Clone()
	u2.PII.EmailCipher[0], u2.PasswordHistory[0] = 9, "x"
	assert.Equal(t, byte(1), u.PII.EmailCipher[0], "Clone 为深拷贝")
	assert.Equal(t, "h", u.PasswordHistory[0])
	now := time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)
	assert.False(t, u.Locked(now))
	later := now.Add(time.Minute)
	u.LockedUntil = &later
	assert.True(t, u.Locked(now))
	assert.False(t, u.Locked(later), "到期即解锁")
}
