//go:build integration

package server

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// appITEnv 是 AppService 装配用例的一个独立租户：内置与自定义角色、部门 总部 → {D1, D2}、负责人 owner（D1）。
type appITEnv struct {
	e      *testEnv
	tenant uuid.UUID
	fx     *userITFixture
	padm   context.Context
	apps   iamv1.AppServiceClient
	users  iamv1.UserServiceClient
	depts  iamv1.DepartmentServiceClient
	d1, d2 string
	// owner 为 D1 中的有效用户（users/<id>）。
	owner string
	// 应用可绑定的角色：adminRole 为 tenant_admin（高权限）、lowRole 为 device:*:read、devAll 为 device:*:*（均为 ALL）。
	adminRole, lowRole, devAll string
}

// newAppITEnv 创建套餐为 plan 的租户并准备角色、部门与负责人。
func newAppITEnv(t *testing.T, e *testEnv, plan string) *appITEnv {
	t.Helper()
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{Plan: plan})
	fx := newUserITFixture(e, tenant)
	x := &appITEnv{
		e: e, tenant: tenant, fx: fx, padm: roleITPadm(t, e, tenant), apps: iamv1.NewAppServiceClient(e.conn),
		users: iamv1.NewUserServiceClient(e.conn), depts: iamv1.NewDepartmentServiceClient(e.conn),
	}
	x.adminRole = "roles/" + fx.templateRole(t, biz.TemplateTenantAdmin).String()
	fx.templateRole(t, "tenant_viewer")
	fx.templateRole(t, biz.TemplateTenantSecurityAdmin)
	x.lowRole = "roles/" + fx.role(t, "app_dev_read", "device:*:read").String()
	x.devAll = "roles/" + fx.role(t, "app_dev_all", "device:*:*").String()
	fx.role(t, "app_low_admin", "iam:app:*", "iam:accessKey:*", "device:*:read")
	root := x.dept(t, "总部", "")
	x.d1, x.d2 = x.dept(t, "D1", root), x.dept(t, "D2", root)
	x.owner = x.user(t, "app-owner", x.d1)
	return x
}

func (x *appITEnv) dept(t *testing.T, name, parent string) string {
	t.Helper()
	d, err := x.depts.CreateDepartment(x.padm, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{DisplayName: name, Parent: parent},
	})
	require.NoError(t, err)
	return d.GetName()
}

// user 经 padm 创建部门 dept 中的用户，返回资源名。
func (x *appITEnv) user(t *testing.T, username, dept string) string {
	t.Helper()
	u, err := x.users.CreateUser(x.padm, &iamv1.CreateUserRequest{User: &iamv1.User{Username: username, Department: dept}})
	require.NoError(t, err)
	return u.GetName()
}

// caller 创建部门 dept 中的真实用户，返回其令牌：持有角色 roles，数据范围 ds（部门为 orgs）。
func (x *appITEnv) caller(t *testing.T, username, dept string, ds principal.DataScope, orgs []string,
	roles ...string,
) context.Context {
	t.Helper()
	return x.token(t, x.user(t, username, dept), ds, orgs, roles...)
}

// token 返回已有用户 user（users/<id>）的令牌：持有角色 roles，数据范围 ds（部门为 orgs）。
func (x *appITEnv) token(t *testing.T, user string, ds principal.DataScope, orgs []string, roles ...string,
) context.Context {
	t.Helper()
	p := &principal.Principal{
		Type: principal.TypeUser, ID: t2ID(t, user).String(), TenantID: x.tenant.String(), Roles: roles, DataScope: ds,
	}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, t2ID(t, o).String())
	}
	return withToken(x.e.apigw.token(t, p))
}

// createApp 经 padm 创建应用（负责人 owner、角色 roles）。
func (x *appITEnv) createApp(t *testing.T, name, owner string, roles ...string) *iamv1.App {
	t.Helper()
	a, err := x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: name, Roles: roles, Owner: owner,
	}})
	require.NoError(t, err)
	return a
}

// insertKey 直接写入应用的访问密钥（expire 为 nil 表示长期有效），返回 AK。
func (x *appITEnv) insertKey(t *testing.T, app string, expire *time.Time) string {
	t.Helper()
	now := time.Now().UTC()
	ak, _ := data.NewCredentialGenerator().NewCredentials(x.tenant)
	err := x.fx.tx.InTx(context.Background(), x.tenant, func(ctx context.Context) error {
		return data.NewAccessKeyRepo(x.fx.d).InsertAccessKey(ctx, &biz.AccessKey{
			ID: uuid.Must(uuid.NewV7()), TenantID: x.tenant, AppID: t2ID(t, app), AccessKeyID: ak,
			SecretCipher: []byte("cipher"), KeyVersion: 1, ExpireAt: expire, CreatedAt: now, UpdatedAt: now,
			CreatedBy: "system:test", UpdatedBy: "system:test",
		})
	})
	require.NoError(t, err)
	return ak
}

// count 在本租户事务中执行返回单个计数的查询。
func (x *appITEnv) count(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	err := x.e.db.App.InTx(db.WithTenant(context.Background(), x.tenant.String()), func(ctx context.Context) error {
		return x.e.db.App.Conn(ctx).Raw(sql, args...).Row().Scan(&n)
	})
	require.NoError(t, err)
	return n
}

// outboxRows 返回本租户 outbox 的行数。
func (x *appITEnv) outboxRows(t *testing.T) int {
	t.Helper()
	return len(deptOutbox(t, x.e, x.tenant))
}

// audits 返回本租户 outbox 中 subject 为 subject、资源为 resource 的审计。
func (x *appITEnv) audits(t *testing.T, subject, resource string) []*eventv1.AuditRecord {
	t.Helper()
	var out []*eventv1.AuditRecord
	for _, row := range deptOutbox(t, x.e, x.tenant) {
		if row.Subject != subject {
			continue
		}
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(row.Payload, rec))
		if rec.GetResourceName() == resource {
			out = append(out, rec)
		}
	}
	return out
}

// changes 返回本租户 outbox 中针对应用 app 的 dom.iam.app.changed 载荷（按写入顺序）。
func (x *appITEnv) changes(t *testing.T, app string) []*iamv1.AppChangedPayload {
	t.Helper()
	var out []*iamv1.AppChangedPayload
	for _, row := range deptOutbox(t, x.e, x.tenant) {
		if row.Subject != "dom.iam.app.changed" {
			continue
		}
		ev := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(row.Payload, ev))
		p := &iamv1.AppChangedPayload{}
		require.NoError(t, ev.GetPayload().UnmarshalTo(p))
		if p.GetAppId() == t2ID(t, app).String() {
			out = append(out, p)
		}
	}
	return out
}

// appITErr 断言 gRPC 错误的 reason 与 metadata（md 只比较给出的键）。
func appITErr(t *testing.T, err error, reason string, md map[string]string) {
	t.Helper()
	require.Error(t, err)
	got := grpcx.FromError(err)
	assert.Equal(t, reason, got.Reason(), "%v", err)
	for k, v := range md {
		assert.Equal(t, v, got.Metadata()[k], "metadata %s: %v", k, err)
	}
}

// issueKey 经 padm 为应用 app 签发一个长期有效的访问密钥（响应含一次性 SK）。
func (x *appITEnv) issueKey(t *testing.T, app string) *iamv1.AccessKey {
	t.Helper()
	k, err := x.apps.CreateAccessKey(x.padm, &iamv1.CreateAccessKeyRequest{Parent: app, AccessKey: &iamv1.AccessKey{}})
	require.NoError(t, err)
	return k
}

// target 返回鉴权矩阵的调用目标：应用 app 与经 padm 为它签发的一个访问密钥。
func (x *appITEnv) target(t *testing.T, app string) appITTarget {
	t.Helper()
	return appITTarget{app: app, key: x.issueKey(t, app).GetName()}
}

// appITTarget 是鉴权矩阵中一次调用的目标：应用与它的一个访问密钥（资源名）。
type appITTarget struct{ app, key string }

// appITRPC 是鉴权矩阵中的一个方法：call 以 tg 为目标（ListApps、CreateApp 忽略它）。
type appITRPC struct {
	name string
	// byID 为按资源名访问单个应用（或其下访问密钥）的方法。
	byID bool
	call func(ctx context.Context, tg appITTarget) error
}

// appITRPCs 返回 AppService 的 12 个方法（7 个应用方法、5 个访问密钥方法）；CreateApp 以 owner 为负责人、roles 为角色。
func appITRPCs(c iamv1.AppServiceClient, owner string, roles ...string) []appITRPC {
	desc := &fieldmaskpb.FieldMask{Paths: []string{"description"}}
	return append([]appITRPC{
		{name: "GetApp", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.GetApp(ctx, &iamv1.GetAppRequest{Name: tg.app})
			return err
		}},
		{name: "ListApps", call: func(ctx context.Context, _ appITTarget) error {
			_, err := c.ListApps(ctx, &iamv1.ListAppsRequest{})
			return err
		}},
		{name: "CreateApp", call: func(ctx context.Context, _ appITTarget) error {
			_, err := c.CreateApp(ctx, &iamv1.CreateAppRequest{App: &iamv1.App{
				DisplayName: "matrix-" + uuid.NewString()[:8], Roles: roles, Owner: owner,
			}})
			return err
		}},
		{name: "UpdateApp", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.UpdateApp(ctx, &iamv1.UpdateAppRequest{
				App: &iamv1.App{Name: tg.app, Description: "matrix-" + uuid.NewString()}, UpdateMask: desc,
			})
			return err
		}},
		{name: "DisableApp", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.DisableApp(ctx, &iamv1.DisableAppRequest{Name: tg.app})
			return err
		}},
		{name: "EnableApp", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.EnableApp(ctx, &iamv1.EnableAppRequest{Name: tg.app})
			return err
		}},
		{name: "DeleteApp", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.DeleteApp(ctx, &iamv1.DeleteAppRequest{Name: tg.app, Force: true})
			return err
		}},
	}, appITKeyRPCs(c)...)
}

// appITKeyRPCs 返回 AppService 的 5 个访问密钥方法（都以应用或其下的密钥为目标）。
func appITKeyRPCs(c iamv1.AppServiceClient) []appITRPC {
	return []appITRPC{
		{name: "GetAccessKey", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.GetAccessKey(ctx, &iamv1.GetAccessKeyRequest{Name: tg.key})
			return err
		}},
		{name: "ListAccessKeys", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.ListAccessKeys(ctx, &iamv1.ListAccessKeysRequest{Parent: tg.app})
			return err
		}},
		{name: "CreateAccessKey", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.CreateAccessKey(ctx, &iamv1.CreateAccessKeyRequest{Parent: tg.app, AccessKey: &iamv1.AccessKey{}})
			return err
		}},
		{name: "DeleteAccessKey", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.DeleteAccessKey(ctx, &iamv1.DeleteAccessKeyRequest{Name: tg.key})
			return err
		}},
		{name: "RotateAccessKey", byID: true, call: func(ctx context.Context, tg appITTarget) error {
			_, err := c.RotateAccessKey(ctx, &iamv1.RotateAccessKeyRequest{Name: tg.key})
			return err
		}},
	}
}

// TestRegisterAppService 覆盖设计第 7.4、9.4 节与规格 8.1 / 8.4 的应用方法：鉴权矩阵、功能与安全用例、负责人联动审计值。
func TestRegisterAppService(t *testing.T) {
	e := startServer(t)
	t.Run("鉴权矩阵", func(t *testing.T) { appITMatrix(t, e) })
	t.Run("功能用例：创建", func(t *testing.T) { appITCreate(t, e) })
	t.Run("功能用例：修改", func(t *testing.T) { appITUpdate(t, e) })
	t.Run("功能用例：禁用与启用", func(t *testing.T) { appITState(t, e) })
	t.Run("功能用例：删除", func(t *testing.T) { appITDelete(t, e) })
	t.Run("负责人联动禁用的审计前后值", func(t *testing.T) { appITOwnerCascade(t, e) })
	t.Run("功能用例：访问密钥", func(t *testing.T) { appITKeys(t, e) })
	t.Run("SK 不泄露", func(t *testing.T) { appITSecretNotLeaked(t, e) })
	t.Run("装配：过期访问密钥清理", func(t *testing.T) { appITCleanupWiring(t, e) })
}

// appITMatrix 覆盖鉴权矩阵（应用方法部分）。
func appITMatrix(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	rpcs := appITRPCs(x.apps, x.owner, x.lowRole)
	fresh := func(t *testing.T, role string) appITTarget {
		return x.target(t, x.createApp(t, "fresh-"+uuid.NewString()[:8], x.owner, role).GetName())
	}

	// 系统管理员（应用角色为其自身覆盖的 tenant_admin）、低权限应用管理员（对低权限应用）、padm 代租户：全部成功。
	succeed := []struct {
		who  string
		ctx  context.Context
		role string
	}{
		{"系统管理员", x.caller(t, "app-sysadmin", x.d1, principal.ScopeAll, nil, biz.TemplateTenantAdmin), x.adminRole},
		{"低权限应用管理员对低权限应用", x.caller(t, "app-low", x.d1, principal.ScopeAll, nil, "app_low_admin"), x.lowRole},
		{"padm 代租户（含高权限应用）", x.padm, x.adminRole},
	}
	for _, s := range succeed {
		for _, r := range appITRPCs(x.apps, x.owner, s.role) {
			require.NoError(t, r.call(s.ctx, fresh(t, s.role)), "%s %s", s.who, r.name)
		}
	}
	// padm 的审计记录操作者所属租户为平台租户；代租户创建应用必须指定负责人。
	padmApp := x.createApp(t, "padm-app", x.owner, x.lowRole)
	recs := x.audits(t, "audit.iam.app.created", padmApp.GetName())
	require.Len(t, recs, 1)
	assert.Equal(t, biz.PlatformTenantID.String(), recs[0].GetActorTenantId())
	_, err := x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{DisplayName: "no-owner", Roles: []string{x.lowRole}}})
	appITErr(t, err, "INVALID_ARGUMENT", map[string]string{"field.app.owner": "代租户创建应用时必须指定负责人"})

	// 低权限应用管理员对高权限应用：读取（含密钥）与禁用成功，其余写操作（含全部密钥写操作）check=target。
	low := x.caller(t, "app-low2", x.d1, principal.ScopeAll, nil, "app_low_admin")
	high := x.target(t, x.createApp(t, "high", x.owner, x.adminRole).GetName())
	for _, r := range rpcs {
		err := r.call(low, high)
		switch r.name {
		case "GetApp", "ListApps", "CreateApp", "DisableApp", "GetAccessKey", "ListAccessKeys":
			require.NoError(t, err, r.name)
		default:
			appITErr(t, err, "PERMISSION_NOT_GRANTABLE",
				map[string]string{"check": "target", "app_id": t2ID(t, high.app).String()})
		}
	}
	_, err = x.apps.UpdateApp(low, &iamv1.UpdateAppRequest{
		App: &iamv1.App{Name: high.app}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"ip_allowlist"}},
	})
	appITErr(t, err, "PERMISSION_NOT_GRANTABLE", map[string]string{"check": "target"})

	// 部门范围应用管理员（D1 及下级）：D1 负责人的应用可见，D2 负责人的应用 APP_NOT_FOUND 且不在列表中。
	dept := x.caller(t, "app-dept", x.d1, principal.ScopeOrgAndBelow, []string{x.d1}, "app_low_admin")
	inD1 := x.createApp(t, "in-d1", x.owner, x.lowRole).GetName()
	inD2 := x.target(t, x.createApp(t, "in-d2", x.user(t, "app-d2-owner", x.d2), x.lowRole).GetName())
	_, err = x.apps.GetApp(dept, &iamv1.GetAppRequest{Name: inD1})
	require.NoError(t, err)
	_, err = x.apps.ListAccessKeys(dept, &iamv1.ListAccessKeysRequest{Parent: inD1})
	require.NoError(t, err)
	list, err := x.apps.ListApps(dept, &iamv1.ListAppsRequest{PageSize: 500})
	require.NoError(t, err)
	names := make([]string, 0, len(list.GetApps()))
	for _, a := range list.GetApps() {
		names = append(names, a.GetName())
	}
	assert.Contains(t, names, inD1)
	assert.NotContains(t, names, inD2.app)
	for _, r := range rpcs {
		if r.byID {
			appITErr(t, r.call(dept, inD2), "APP_NOT_FOUND", map[string]string{"app_id": t2ID(t, inD2.app).String()})
		}
	}

	// 其余主体：每个方法都被拒绝。
	basic := newAppITEnv(t, e, "basic")
	other := newAppITEnv(t, e, "standard")
	target := fresh(t, x.lowRole)
	otherAdmin := other.caller(t, "app-other", other.d1, principal.ScopeAll, nil, biz.TemplateTenantAdmin)
	_, err = x.apps.CreateApp(otherAdmin, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "外租户负责人", Owner: x.owner, Roles: []string{other.lowRole},
	}})
	roleITAssertErr(t, err, biz.ErrUserNotFound, nil)
	_, err = x.apps.CreateApp(otherAdmin, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "外租户角色", Owner: other.owner, Roles: []string{x.lowRole},
	}})
	roleITAssertErr(t, err, biz.ErrRoleNotFound, nil)
	foreignList, err := x.apps.ListApps(otherAdmin, &iamv1.ListAppsRequest{})
	require.NoError(t, err)
	assert.Empty(t, foreignList.GetApps())
	assert.Zero(t, foreignList.GetTotalSize())
	denied := []struct {
		who    string
		ctx    context.Context
		byID   bool
		code   errorx.Code
		reason string
	}{
		{
			who: "查看者", ctx: x.caller(t, "app-viewer", x.d1, principal.ScopeAll, nil, "tenant_viewer"),
			code: errorx.CodePermissionDenied,
		},
		{
			who: "安全管理员", ctx: x.caller(t, "app-sec", x.d1, principal.ScopeAll, nil, biz.TemplateTenantSecurityAdmin),
			code: errorx.CodePermissionDenied,
		},
		{
			who: "应用主体", ctx: roleITToken(t, e, principal.TypeApp, x.tenant, biz.TemplateTenantAdmin),
			code: errorx.CodePermissionDenied,
		},
		{
			who: "服务主体", ctx: withToken(e.apigw.token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"})),
			code: errorx.CodePermissionDenied,
		},
		{who: "无令牌", ctx: context.Background(), code: errorx.CodeUnauthenticated},
		{who: "平台租户的 padm", ctx: withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeUser, ID: uuid.NewString(), TenantID: biz.PlatformTenantID.String(), PlatformAdmin: true,
			DataScope: principal.ScopeAll,
		})), reason: "FEATURE_NOT_ENABLED"},
		{who: "basic 套餐的系统管理员", ctx: basic.caller(t, "app-basic", basic.d1, principal.ScopeAll, nil,
			biz.TemplateTenantAdmin), reason: "FEATURE_NOT_ENABLED"},
		{who: "其他租户的系统管理员", ctx: otherAdmin, byID: true, reason: "APP_NOT_FOUND"},
	}
	for _, d := range denied {
		for _, r := range rpcs {
			if d.byID && !r.byID {
				continue
			}
			err := r.call(d.ctx, target)
			if d.reason != "" {
				appITErr(t, err, d.reason, nil)
				if d.reason == "FEATURE_NOT_ENABLED" {
					assert.Equal(t, "open_api", grpcx.FromError(err).Metadata()["feature"], "%s %s", d.who, r.name)
				}
				continue
			}
			assert.Equal(t, d.code, userITCode(err), "%s %s: %v", d.who, r.name, err)
		}
	}
	_, err = x.apps.GetApp(x.padm, &iamv1.GetAppRequest{Name: target.app})
	require.NoError(t, err, "被拒绝的调用没有修改目标应用")
	keys, err := x.apps.ListAccessKeys(x.padm, &iamv1.ListAccessKeysRequest{Parent: target.app})
	require.NoError(t, err)
	require.Len(t, keys.GetAccessKeys(), 1, "被拒绝的调用没有签发、轮换或删除密钥")
	assert.Equal(t, target.key, keys.GetAccessKeys()[0].GetName())
	assert.Nil(t, keys.GetAccessKeys()[0].GetExpireTime())
}

// appITCreate 覆盖 CreateApp：落库与角色绑定、审计且不发布事件、重名、角色 / scopes 越权、不可分配模板、负责人不可见。
func appITCreate(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	adminUser := x.user(t, "app-admin", x.d1)
	admin := x.token(t, adminUser, principal.ScopeAll, nil, biz.TemplateTenantAdmin)
	a, err := x.apps.CreateApp(admin, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "订单同步", Description: "同步订单", Roles: []string{x.adminRole}, Scopes: []string{"iam:user:read"},
		IpAllowlist: []string{"192.0.2.1", "10.1.2.3/8"}, RateLimit: &iamv1.App_RateLimit{RequestsPerSecond: 100},
	}})
	require.NoError(t, err)
	assert.Equal(t, iamv1.App_STATE_ACTIVE, a.GetState())
	assert.Equal(t, []string{"10.0.0.0/8", "192.0.2.1/32"}, a.GetIpAllowlist())
	assert.Equal(t, int32(100), a.GetRateLimit().GetRequestsPerSecond())
	assert.Equal(t, `"1"`, a.GetEtag())
	id := t2ID(t, a.GetName())
	assert.Equal(t, int64(1), x.count(t, "SELECT count(*) FROM app WHERE tenant_id = ? AND id = ?", x.tenant, id))
	assert.Equal(t, int64(1), x.count(t, `SELECT count(*) FROM role_binding WHERE tenant_id = ? AND subject_type = 'app'
AND subject_id = ? AND role_id = ?`, x.tenant, id, t2ID(t, x.adminRole)))
	require.Len(t, x.audits(t, "audit.iam.app.created", a.GetName()), 1)
	assert.Empty(t, x.changes(t, a.GetName()), "CreateApp 不发布 app.changed")
	got, err := x.apps.GetApp(admin, &iamv1.GetAppRequest{Name: a.GetName()})
	require.NoError(t, err)
	// 库中时间为微秒精度，比较时间之外的字段。
	assert.WithinDuration(t, a.GetCreateTime().AsTime(), got.GetCreateTime().AsTime(), time.Microsecond)
	created, read := proto.CloneOf(a), proto.CloneOf(got)
	created.CreateTime, created.UpdateTime, read.CreateTime, read.UpdateTime = nil, nil, nil, nil
	assert.True(t, proto.Equal(created, read), "创建返回值与读取一致：%v / %v", created, read)
	assert.Equal(t, adminUser, got.GetOwner(), "默认负责人为调用方本人")

	_, err = x.apps.CreateApp(admin, &iamv1.CreateAppRequest{App: &iamv1.App{DisplayName: "订单同步", Roles: []string{x.adminRole}}})
	appITErr(t, err, "APP_NAME_DUPLICATED", map[string]string{"display_name": "订单同步"})

	low := x.caller(t, "app-low", x.d1, principal.ScopeAll, nil, "app_low_admin")
	_, err = x.apps.CreateApp(low, &iamv1.CreateAppRequest{App: &iamv1.App{DisplayName: "越权", Roles: []string{x.adminRole}}})
	appITErr(t, err, "PERMISSION_NOT_GRANTABLE", map[string]string{"check": "permission"})

	roleITInsertBuiltin(t, e, x.tenant, biz.TemplatePlatformSuperAdmin)
	var psa uuid.UUID
	require.NoError(t, x.e.db.App.InTx(db.WithTenant(context.Background(), x.tenant.String()), func(ctx context.Context) error {
		return x.e.db.App.Conn(ctx).Raw("SELECT id FROM role WHERE tenant_id = ? AND code = ?", x.tenant,
			biz.TemplatePlatformSuperAdmin).Row().Scan(&psa)
	}))
	_, err = x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "psa", Roles: []string{"roles/" + psa.String()}, Owner: x.owner,
	}})
	appITErr(t, err, "PERMISSION_NOT_GRANTABLE", map[string]string{"check": "permission"})

	_, err = x.apps.CreateApp(admin, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "平台权限", Roles: []string{x.adminRole}, Scopes: []string{"iam:tenant:read"},
	}})
	appITErr(t, err, "PERMISSION_NOT_GRANTABLE", map[string]string{"check": "permission", "permission": "iam:tenant:read"})

	dept := x.caller(t, "app-dept", x.d1, principal.ScopeOrgAndBelow, []string{x.d1}, "app_low_admin")
	d2User := x.user(t, "app-d2", x.d2)
	_, err = x.apps.CreateApp(dept, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "d2", Roles: []string{x.lowRole}, Owner: d2User,
	}})
	appITErr(t, err, "USER_NOT_FOUND", map[string]string{"user_id": t2ID(t, d2User).String()})
	assert.Equal(t, int64(0), x.count(t, "SELECT count(*) FROM app WHERE tenant_id = ? AND display_name IN ('越权', 'psa', '平台权限', 'd2')",
		x.tenant), "被拒绝的创建没有落库")
}

// appITUpdate 覆盖 UpdateApp：修改后判定（清空 scopes）、改描述的 revision / 事件 / 审计、同值无增量、子路径被拒、移交给已禁用用户。
func appITUpdate(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	a, err := x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "窄", Roles: []string{x.devAll}, Scopes: []string{"device:*:read"}, Owner: x.owner,
	}})
	require.NoError(t, err)
	ak1, ak2 := x.insertKey(t, a.GetName(), nil), x.insertKey(t, a.GetName(), nil)
	low := x.caller(t, "app-low", x.d1, principal.ScopeAll, nil, "app_low_admin")

	_, err = x.apps.UpdateApp(low, &iamv1.UpdateAppRequest{
		App: &iamv1.App{Name: a.GetName()}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"scopes"}},
	})
	appITErr(t, err, "PERMISSION_NOT_GRANTABLE", map[string]string{"check": "target", "permission": "device:*:*"})

	got, err := x.apps.UpdateApp(low, &iamv1.UpdateAppRequest{
		App:        &iamv1.App{Name: a.GetName(), Description: "新描述", Etag: a.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "新描述", got.GetDescription())
	assert.Equal(t, `"2"`, got.GetEtag())
	changes := x.changes(t, a.GetName())
	require.Len(t, changes, 1)
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_UPDATED, changes[0].GetChange())
	want := []string{ak1, ak2}
	slices.Sort(want)
	assert.Equal(t, want, changes[0].GetAccessKeyIds())
	recs := x.audits(t, "audit.iam.app.updated", a.GetName())
	require.Len(t, recs, 1)
	assert.Equal(t, []string{"description"}, recs[0].GetChangedFields())

	before := x.outboxRows(t)
	_, err = x.apps.UpdateApp(low, &iamv1.UpdateAppRequest{
		App:        &iamv1.App{Name: a.GetName(), Description: "新描述"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
	})
	require.NoError(t, err)
	assert.Equal(t, before, x.outboxRows(t), "同值更新没有 outbox 增量")

	_, err = x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
		App:        &iamv1.App{Name: a.GetName(), RateLimit: &iamv1.App_RateLimit{Burst: 5}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"rate_limit.burst"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err), "%v", err)

	v := x.user(t, "app-v", x.d1)
	_, err = x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: v})
	require.NoError(t, err)
	_, err = x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
		App: &iamv1.App{Name: a.GetName(), Owner: v}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"owner"}},
	})
	appITErr(t, err, "INVALID_ARGUMENT", map[string]string{"field.app.owner": "负责人须为有效用户"})
}

// appITState 覆盖 DisableApp / EnableApp：事件、幂等无增量、负责人禁用后启用被拒。
func appITState(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	a := x.createApp(t, "状态", x.owner, x.lowRole)
	ak := x.insertKey(t, a.GetName(), nil)

	got, err := x.apps.DisableApp(x.padm, &iamv1.DisableAppRequest{Name: a.GetName(), Etag: a.GetEtag()})
	require.NoError(t, err)
	assert.Equal(t, iamv1.App_STATE_DISABLED, got.GetState())
	before := x.outboxRows(t)
	_, err = x.apps.DisableApp(x.padm, &iamv1.DisableAppRequest{Name: a.GetName()})
	require.NoError(t, err)
	assert.Equal(t, before, x.outboxRows(t), "重复禁用没有增量")
	got, err = x.apps.EnableApp(x.padm, &iamv1.EnableAppRequest{Name: a.GetName(), Etag: got.GetEtag()})
	require.NoError(t, err)
	assert.Equal(t, iamv1.App_STATE_ACTIVE, got.GetState())
	changes := x.changes(t, a.GetName())
	require.Len(t, changes, 2)
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_DISABLED, changes[0].GetChange())
	assert.Equal(t, []string{ak}, changes[0].GetAccessKeyIds())
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_ENABLED, changes[1].GetChange())
	require.Len(t, x.audits(t, "audit.iam.app.enabled", a.GetName()), 1)

	_, err = x.apps.EnableApp(x.padm, &iamv1.EnableAppRequest{Name: a.GetName(), Etag: `"1"`})
	appITErr(t, err, "CONFLICT", nil)

	owner := x.user(t, "app-owner2", x.d1)
	b := x.createApp(t, "负责人禁用", owner, x.lowRole)
	_, err = x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: owner})
	require.NoError(t, err)
	got, err = x.apps.GetApp(x.padm, &iamv1.GetAppRequest{Name: b.GetName()})
	require.NoError(t, err)
	assert.Equal(t, iamv1.App_STATE_DISABLED, got.GetState(), "负责人禁用时应用联动禁用")
	_, err = x.apps.EnableApp(x.padm, &iamv1.EnableAppRequest{Name: b.GetName()})
	appITErr(t, err, "PRECONDITION_FAILED", map[string]string{"owner": owner})
}

// appITDelete 覆盖 DeleteApp：非强制删除被有效密钥阻止；强制删除级联删除并逐个资源审计。
func appITDelete(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	a := x.createApp(t, "删除", x.owner, x.lowRole, x.devAll)
	valid := x.insertKey(t, a.GetName(), nil)
	expired := time.Now().Add(-time.Hour)
	old := x.insertKey(t, a.GetName(), &expired)
	id := t2ID(t, a.GetName())

	_, err := x.apps.DeleteApp(x.padm, &iamv1.DeleteAppRequest{Name: a.GetName()})
	appITErr(t, err, "PRECONDITION_FAILED", map[string]string{"access_keys": "1"})

	_, err = x.apps.DeleteApp(x.padm, &iamv1.DeleteAppRequest{Name: a.GetName(), Force: true, Etag: a.GetEtag()})
	require.NoError(t, err)
	assert.Zero(t, x.count(t, "SELECT count(*) FROM app WHERE tenant_id = ? AND id = ?", x.tenant, id))
	assert.Zero(t, x.count(t, "SELECT count(*) FROM app_access_key WHERE tenant_id = ? AND app_id = ?", x.tenant, id))
	assert.Zero(t, x.count(t, "SELECT count(*) FROM role_binding WHERE tenant_id = ? AND subject_id = ?", x.tenant, id))
	changes := x.changes(t, a.GetName())
	require.Len(t, changes, 1)
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_DELETED, changes[0].GetChange())
	assert.ElementsMatch(t, []string{valid, old}, changes[0].GetAccessKeyIds())
	require.Len(t, x.audits(t, "audit.iam.app.deleted", a.GetName()), 1)
	var keyAudits int
	for _, row := range deptOutbox(t, e, x.tenant) {
		if row.Subject != "audit.iam.access_key.deleted" {
			continue
		}
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(row.Payload, rec))
		assert.True(t, strings.HasPrefix(rec.GetResourceName(), a.GetName()+"/accessKeys/"), rec.GetResourceName())
		assert.NotContains(t, rec.GetOldValue().AsMap(), "secret_access_key")
		keyAudits++
	}
	assert.Equal(t, 2, keyAudits, "每个被删除的密钥一条审计")

	_, err = x.apps.GetApp(x.padm, &iamv1.GetAppRequest{Name: a.GetName()})
	appITErr(t, err, "APP_NOT_FOUND", nil)
}

// appITOwnerCascade 覆盖负责人联动禁用应用的审计前后值（0030 遗留）：DisableUser 与 DeleteUser 各一例。
func appITOwnerCascade(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	for _, op := range []string{"disable", "delete"} {
		owner := x.user(t, "app-cascade-"+op, x.d1)
		a := x.createApp(t, "联动-"+op, owner, x.lowRole, x.devAll)
		var err error
		if op == "disable" {
			_, err = x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: owner})
		} else {
			_, err = x.users.DeleteUser(x.padm, &iamv1.DeleteUserRequest{Name: owner})
		}
		require.NoError(t, err)
		recs := x.audits(t, "audit.iam.app.disabled", a.GetName())
		require.Len(t, recs, 1, op)
		oldV, newV := recs[0].GetOldValue().AsMap(), recs[0].GetNewValue().AsMap()
		assert.Equal(t, "STATE_ACTIVE", oldV["state"], op)
		assert.Equal(t, "STATE_DISABLED", newV["state"], op)
		assert.Equal(t, oldV["roles"], newV["roles"], op)
		assert.Len(t, newV["roles"], 2, op)
		assert.NotEqual(t, oldV["etag"], newV["etag"], op)
		assert.Equal(t, []string{"state"}, recs[0].GetChangedFields(), op)
	}
}

// appITKeyID 返回访问密钥资源名 apps/{app}/accessKeys/{id} 中的密钥 ID。
func appITKeyID(t *testing.T, name string) uuid.UUID {
	t.Helper()
	return uuid.MustParse(name[strings.LastIndexByte(name, '/')+1:])
}

// exec 在本租户事务中执行一条写语句。
func (x *appITEnv) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	err := x.e.db.App.InTx(db.WithTenant(context.Background(), x.tenant.String()), func(ctx context.Context) error {
		return x.e.db.App.Conn(ctx).Exec(sql, args...).Error
	})
	require.NoError(t, err)
}

// appITKeys 覆盖访问密钥的功能用例：签发（一次性 SK、上限 2）、读取不含 SK、列表倒序与分页、删除、默认宽限的轮换、
// 两个有效密钥时的轮换、已过期密钥的列表状态与轮换、跨应用访问、已禁用应用的签发。
func appITKeys(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	// 系统管理员（tenant_admin 模板不含 device:*）管理以 tenant_admin 角色创建的应用。
	a := x.createApp(t, "密钥", x.owner, x.adminRole)
	admin := x.caller(t, "app-key-admin", x.d1, principal.ScopeAll, nil, biz.TemplateTenantAdmin)

	k1, err := x.apps.CreateAccessKey(admin, &iamv1.CreateAccessKeyRequest{
		Parent: a.GetName(), AccessKey: &iamv1.AccessKey{Ttl: durationpb.New(48 * time.Hour)},
	})
	require.NoError(t, err)
	assert.Len(t, k1.GetSecretAccessKey(), 43, "SK 为 32 字节随机数的 base64url")
	tid, ok := biz.ParseAccessKeyID(k1.GetAccessKeyId())
	require.True(t, ok, k1.GetAccessKeyId())
	assert.Equal(t, x.tenant, tid, "AK 内嵌租户")
	assert.Equal(t, iamv1.AccessKey_STATE_ACTIVE, k1.GetState())
	assert.WithinDuration(t, time.Now().Add(48*time.Hour), k1.GetExpireTime().AsTime(), time.Minute)
	require.Len(t, x.audits(t, "audit.iam.access_key.created", k1.GetName()), 1)
	assert.Empty(t, x.changes(t, a.GetName()), "CreateAccessKey 不发布 app.changed")
	got, err := x.apps.GetAccessKey(admin, &iamv1.GetAccessKeyRequest{Name: k1.GetName()})
	require.NoError(t, err)
	assert.Empty(t, got.GetSecretAccessKey(), "读取不含 SK")
	assert.Equal(t, k1.GetAccessKeyId(), got.GetAccessKeyId())

	k2, err := x.apps.CreateAccessKey(admin, &iamv1.CreateAccessKeyRequest{Parent: a.GetName(), AccessKey: &iamv1.AccessKey{}})
	require.NoError(t, err)
	assert.Nil(t, k2.GetExpireTime(), "都不填表示长期有效")
	_, err = x.apps.CreateAccessKey(admin, &iamv1.CreateAccessKeyRequest{Parent: a.GetName(), AccessKey: &iamv1.AccessKey{}})
	appITErr(t, err, "ACCESS_KEY_LIMIT_EXCEEDED", map[string]string{"limit": "2"})

	// 列表按创建时间倒序、分页，不含 SK。
	page, err := x.apps.ListAccessKeys(admin, &iamv1.ListAccessKeysRequest{Parent: a.GetName(), PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page.GetAccessKeys(), 1)
	assert.Equal(t, k2.GetName(), page.GetAccessKeys()[0].GetName())
	assert.Empty(t, page.GetAccessKeys()[0].GetSecretAccessKey())
	page, err = x.apps.ListAccessKeys(admin, &iamv1.ListAccessKeysRequest{
		Parent: a.GetName(), PageSize: 1, PageToken: page.GetNextPageToken(),
	})
	require.NoError(t, err)
	require.Len(t, page.GetAccessKeys(), 1)
	assert.Equal(t, k1.GetName(), page.GetAccessKeys()[0].GetName())
	assert.Empty(t, page.GetNextPageToken())

	// 删除：CHANGE_ACCESS_KEY_DELETED 列出被删除的 AK。
	_, err = x.apps.DeleteAccessKey(admin, &iamv1.DeleteAccessKeyRequest{Name: k2.GetName()})
	require.NoError(t, err)
	_, err = x.apps.GetAccessKey(admin, &iamv1.GetAccessKeyRequest{Name: k2.GetName()})
	appITErr(t, err, "ACCESS_KEY_NOT_FOUND", nil)
	require.Len(t, x.audits(t, "audit.iam.access_key.deleted", k2.GetName()), 1)

	// 默认宽限轮换：旧密钥（原 48 小时后过期）缩短为约 24 小时后，新密钥长期有效。
	rot, err := x.apps.RotateAccessKey(admin, &iamv1.RotateAccessKeyRequest{Name: k1.GetName()})
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(24*time.Hour), rot.GetOldAccessKey().GetExpireTime().AsTime(), time.Minute)
	assert.Empty(t, rot.GetOldAccessKey().GetSecretAccessKey())
	assert.Equal(t, k1.GetName(), rot.GetOldAccessKey().GetName())
	assert.Nil(t, rot.GetNewAccessKey().GetExpireTime())
	assert.Len(t, rot.GetNewAccessKey().GetSecretAccessKey(), 43)
	changes := x.changes(t, a.GetName())
	require.Len(t, changes, 2)
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_ACCESS_KEY_DELETED, changes[0].GetChange())
	assert.Equal(t, []string{k2.GetAccessKeyId()}, changes[0].GetAccessKeyIds())
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_ACCESS_KEY_ROTATED, changes[1].GetChange())
	assert.Equal(t, []string{k1.GetAccessKeyId()}, changes[1].GetAccessKeyIds(), "只含旧 AK")
	rotated := x.audits(t, "audit.iam.access_key.rotated", k1.GetName())
	require.Len(t, rotated, 1)
	assert.Equal(t, []string{"expire_time"}, rotated[0].GetChangedFields())
	require.Len(t, x.audits(t, "audit.iam.access_key.created", rot.GetNewAccessKey().GetName()), 1)

	// 两个有效密钥（宽限中的旧密钥 + 新密钥）：宽限大于 0 的轮换被拒。
	_, err = x.apps.RotateAccessKey(admin, &iamv1.RotateAccessKeyRequest{
		Name: rot.GetNewAccessKey().GetName(), GracePeriod: durationpb.New(time.Hour),
	})
	appITErr(t, err, "ACCESS_KEY_LIMIT_EXCEEDED", map[string]string{"limit": "2"})

	// 已过期（保留期内）的密钥：列表中为 STATE_EXPIRED，不能轮换。
	x.exec(t, "UPDATE app_access_key SET expire_at = now() - interval '1 hour' WHERE tenant_id = ? AND id = ?",
		x.tenant, appITKeyID(t, k1.GetName()))
	all, err := x.apps.ListAccessKeys(admin, &iamv1.ListAccessKeysRequest{Parent: a.GetName()})
	require.NoError(t, err)
	states := map[string]iamv1.AccessKey_State{}
	for _, k := range all.GetAccessKeys() {
		states[k.GetName()] = k.GetState()
	}
	assert.Equal(t, map[string]iamv1.AccessKey_State{
		k1.GetName(): iamv1.AccessKey_STATE_EXPIRED, rot.GetNewAccessKey().GetName(): iamv1.AccessKey_STATE_ACTIVE,
	}, states)
	_, err = x.apps.RotateAccessKey(admin, &iamv1.RotateAccessKeyRequest{Name: k1.GetName()})
	appITErr(t, err, "ACCESS_KEY_NOT_FOUND", nil)

	// 宽限 0：旧密钥立即失效。
	rot0, err := x.apps.RotateAccessKey(admin, &iamv1.RotateAccessKeyRequest{
		Name: rot.GetNewAccessKey().GetName(), GracePeriod: durationpb.New(0),
	})
	require.NoError(t, err)
	assert.Equal(t, iamv1.AccessKey_STATE_EXPIRED, rot0.GetOldAccessKey().GetState())

	// 其他应用下的密钥：ACCESS_KEY_NOT_FOUND。
	b := x.createApp(t, "另一个", x.owner, x.adminRole)
	other := b.GetName() + "/accessKeys/" + appITKeyID(t, rot0.GetNewAccessKey().GetName()).String()
	_, err = x.apps.GetAccessKey(admin, &iamv1.GetAccessKeyRequest{Name: other})
	appITErr(t, err, "ACCESS_KEY_NOT_FOUND", nil)
	_, err = x.apps.DeleteAccessKey(admin, &iamv1.DeleteAccessKeyRequest{Name: other})
	appITErr(t, err, "ACCESS_KEY_NOT_FOUND", nil)

	// 已禁用的应用：签发与轮换返回 APP_DISABLED。
	_, err = x.apps.DisableApp(admin, &iamv1.DisableAppRequest{Name: a.GetName()})
	require.NoError(t, err)
	_, err = x.apps.CreateAccessKey(admin, &iamv1.CreateAccessKeyRequest{Parent: a.GetName(), AccessKey: &iamv1.AccessKey{}})
	appITErr(t, err, "APP_DISABLED", map[string]string{"app_id": t2ID(t, a.GetName()).String()})
	_, err = x.apps.RotateAccessKey(admin, &iamv1.RotateAccessKeyRequest{Name: rot0.GetNewAccessKey().GetName()})
	appITErr(t, err, "APP_DISABLED", nil)
}

// appITSecretNotLeaked 覆盖规格 8.4「SK 不泄露」：签发与轮换之后，租户的 outbox（审计与事件）与密文列都不含 SK 字节，
// key_version 已写入。
func appITSecretNotLeaked(t *testing.T, e *testEnv) {
	x := newAppITEnv(t, e, "standard")
	a := x.createApp(t, "泄露", x.owner, x.lowRole)
	k := x.issueKey(t, a.GetName())
	rot, err := x.apps.RotateAccessKey(x.padm, &iamv1.RotateAccessKeyRequest{Name: k.GetName()})
	require.NoError(t, err)
	require.Positive(t, x.outboxRows(t), "签发与轮换写入了审计与事件")
	for _, sk := range []string{k.GetSecretAccessKey(), rot.GetNewAccessKey().GetSecretAccessKey()} {
		require.Len(t, sk, 43)
		// SK 以十六进制传入后 decode 为 bytea，在二进制列中查找子串。
		skHex := hex.EncodeToString([]byte(sk))
		assert.Zero(t, x.count(t, `SELECT count(*) FROM mq_outbox WHERE tenant_id = ?
AND (position(decode(?, 'hex') IN payload) > 0 OR strpos(headers::text, ?) > 0)`, x.tenant, skHex, sk), "outbox 含 SK")
		assert.Zero(t, x.count(t, `SELECT count(*) FROM app_access_key WHERE tenant_id = ?
AND position(decode(?, 'hex') IN secret_cipher) > 0`, x.tenant, skHex), "密文含 SK 明文")
	}
	assert.Equal(t, int64(2), x.count(t, "SELECT count(*) FROM app_access_key WHERE tenant_id = ? AND app_id = ? AND key_version >= 1",
		x.tenant, t2ID(t, a.GetName())))
}
