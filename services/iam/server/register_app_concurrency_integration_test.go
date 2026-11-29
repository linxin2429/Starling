//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// TestT5Concurrency 覆盖 T5 的并发用例（规格 8.3）：写事务交错时结果等价于某个串行顺序、不留下违反约束的数据；
// 每个用例结束时断言业务连接池没有发生 40P01 / 40001 重试。
func TestT5Concurrency(t *testing.T) {
	e := startServer(t)
	cases := []struct {
		name string
		run  func(t *testing.T, x *t5Env)
	}{
		{"UpdateRole 放宽数据范围与移交应用负责人交错", t5UpdateRoleVsTransferOwner},
		{"EnableApp 与禁用负责人交错", t5EnableVsDisableOwner},
		{"CreateApp 与禁用负责人交错", t5CreateVsDisableOwner},
		{"UpdateApp 增加角色与 DeleteRole 交错", t5AddRoleVsDeleteRole},
		{"移交负责人与禁用新负责人交错", t5TransferVsDisableNewOwner},
		{"同一应用 4 个并发 CreateAccessKey", t5ConcurrentCreateKeys},
		{"RotateAccessKey 与 CreateAccessKey 交错", t5RotateVsCreateKey},
		{"强制 DeleteApp 与 CreateAccessKey 交错", t5DeleteAppVsCreateKey},
		{"禁用负责人、CreateAccessKey 与只改描述的 UpdateApp 交错", t5DisableOwnerVsKeyVsUpdate},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := t2TxMetrics(t, e)
			c.run(t, newT5Env(t, e))
			after := t2TxMetrics(t, e)
			require.Greater(t, after.txs, before.txs, "事务指标应随本用例的请求增加")
			assert.Zero(t, after.retries-before.retries, "按锁顺序执行时不应发生死锁或序列化失败重试")
		})
	}
}

// t5Env 是一个用例的独立租户（standard 套餐，开通 open_api）：复用 t2Env 的客户端与 race，另加 AppService 客户端。
type t5Env struct {
	*t2Env
	apps iamv1.AppServiceClient
}

func newT5Env(t *testing.T, e *testEnv) *t5Env {
	t.Helper()
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{Plan: "standard"})
	return &t5Env{
		t2Env: &t2Env{
			e: e, tenant: tenant, padm: roleITPadm(t, e, tenant),
			depts: iamv1.NewDepartmentServiceClient(e.conn), roles: iamv1.NewRoleServiceClient(e.conn),
			users: iamv1.NewUserServiceClient(e.conn),
		},
		apps: iamv1.NewAppServiceClient(e.conn),
	}
}

// app 经 padm 创建负责人为 owner、角色为 roles 的应用。
func (x *t5Env) app(t *testing.T, name, owner string, roles ...string) *iamv1.App {
	t.Helper()
	a, err := x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: name, Roles: roles, Owner: owner,
	}})
	require.NoError(t, err)
	return a
}

// getApp 经 padm 读取应用。
func (x *t5Env) getApp(t *testing.T, name string) *iamv1.App {
	t.Helper()
	a, err := x.apps.GetApp(x.padm, &iamv1.GetAppRequest{Name: name})
	require.NoError(t, err)
	return a
}

// activeAppsOfDisabledOwners 返回「应用有效而负责人已禁用或已删除」的应用数（应为 0）。
func (x *t5Env) activeAppsOfDisabledOwners(t *testing.T) int64 {
	t.Helper()
	return x.count(t, `SELECT count(*) FROM app a JOIN iam_user u ON u.tenant_id = a.tenant_id AND u.id = a.owner_user_id
WHERE a.tenant_id = ? AND a.state = 'active' AND (u.state <> 'active' OR u.deleted_at IS NOT NULL)`, x.tenant)
}

// t5HoldTenant 是持有租户级锁的 SQL（CreateApp、EnableApp、改角色 / 负责人的 UpdateApp 与 UpdateRole、DisableUser 都先取它）。
const t5HoldTenant = "SELECT 1 FROM tenant_setting WHERE tenant_id = ? FOR UPDATE"

// t5HoldApp 是持有应用行锁的 SQL（访问密钥写操作、DeleteApp、只改描述的 UpdateApp 与联动禁用都对应用行 FOR UPDATE）。
const t5HoldApp = "SELECT id FROM app WHERE tenant_id = ? AND id = ? FOR UPDATE"

// createKey 返回以 padm 为应用 app 签发访问密钥（长期有效）的调用。
func (x *t5Env) createKey(app string) func() error {
	return func() error {
		_, err := x.apps.CreateAccessKey(x.padm, &iamv1.CreateAccessKeyRequest{Parent: app, AccessKey: &iamv1.AccessKey{}})
		return err
	}
}

// validKeys 返回应用 app 当前有效的访问密钥数。
func (x *t5Env) validKeys(t *testing.T, app string) int64 {
	t.Helper()
	return x.count(t, `SELECT count(*) FROM app_access_key WHERE tenant_id = ? AND app_id = ?
AND (expire_at IS NULL OR expire_at > now())`, x.tenant, t2ID(t, app))
}

// t5ConcurrentCreateKeys（第 1 例）：同一应用（无密钥）4 个并发 CreateAccessKey。各请求在应用行锁内统计有效密钥后写入，
// 恰好 2 个成功、2 个 ACCESS_KEY_LIMIT_EXCEEDED，有效密钥恰为 2 个。
func t5ConcurrentCreateKeys(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	a := x.app(t, "t5-app", x.user(t, "t5-u", ""), r.GetName())
	calls := make([]func() error, 4)
	for i := range calls {
		calls[i] = x.createKey(a.GetName())
	}
	errs := x.race(t, t5HoldApp, []any{x.tenant, t2ID(t, a.GetName())}, calls...)
	var ok int
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		appITErr(t, err, "ACCESS_KEY_LIMIT_EXCEEDED", map[string]string{"limit": "2"})
	}
	assert.Equal(t, 2, ok)
	assert.Equal(t, int64(2), x.validKeys(t, a.GetName()))
}

// t5RotateVsCreateKey（第 2 例）：应用有 1 个密钥，RotateAccessKey（宽限 1 小时）与 CreateAccessKey 并发。无论谁先执行，
// 后执行者都看到 2 个有效密钥而被拒（ACCESS_KEY_LIMIT_EXCEEDED），有效密钥不超过 2 个。
func t5RotateVsCreateKey(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	a := x.app(t, "t5-app", x.user(t, "t5-u", ""), r.GetName())
	k, err := x.apps.CreateAccessKey(x.padm, &iamv1.CreateAccessKeyRequest{Parent: a.GetName(), AccessKey: &iamv1.AccessKey{}})
	require.NoError(t, err)
	errs := x.race(t, t5HoldApp, []any{x.tenant, t2ID(t, a.GetName())},
		func() error {
			_, err := x.apps.RotateAccessKey(x.padm, &iamv1.RotateAccessKeyRequest{
				Name: k.GetName(), GracePeriod: durationpb.New(time.Hour),
			})
			return err
		},
		x.createKey(a.GetName()))
	var limited int
	for _, err := range errs {
		if err != nil {
			appITErr(t, err, "ACCESS_KEY_LIMIT_EXCEEDED", map[string]string{"limit": "2"})
			limited++
		}
	}
	assert.Equal(t, 1, limited, "恰好一方被拒：%v", errs)
	assert.LessOrEqual(t, x.validKeys(t, a.GetName()), int64(2))
}

// t5DeleteAppVsCreateKey（第 6 例）：强制 DeleteApp 与 CreateAccessKey 并发。两者都锁应用行：签发先提交时密钥随应用
// 一起删除；删除先提交时签发在锁内读不到应用（APP_NOT_FOUND）。任何情况下都不留下指向已删除应用的密钥。
func t5DeleteAppVsCreateKey(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	a := x.app(t, "t5-app", x.user(t, "t5-u", ""), r.GetName())
	require.NoError(t, x.createKey(a.GetName())())
	errs := x.race(t, t5HoldApp, []any{x.tenant, t2ID(t, a.GetName())},
		func() error {
			_, err := x.apps.DeleteApp(x.padm, &iamv1.DeleteAppRequest{Name: a.GetName(), Force: true})
			return err
		},
		x.createKey(a.GetName()))
	require.NoError(t, errs[0])
	if errs[1] != nil {
		appITErr(t, errs[1], "APP_NOT_FOUND", map[string]string{"app_id": t2ID(t, a.GetName()).String()})
	}
	assert.Zero(t, x.count(t, "SELECT count(*) FROM app WHERE tenant_id = ?", x.tenant))
	assert.Zero(t, x.count(t, `SELECT count(*) FROM app_access_key k WHERE k.tenant_id = ?
AND NOT EXISTS (SELECT 1 FROM app a WHERE a.tenant_id = k.tenant_id AND a.id = k.app_id)`, x.tenant), "悬空密钥")
}

// t5DisableOwnerVsKeyVsUpdate（第 8 例）：负责人 U 的有效应用上，DisableUser(U)、CreateAccessKey 与只改描述的 UpdateApp
// 并发。联动禁用依次取租户级锁、用户行、会话后对应用行 FOR UPDATE；另两者只锁应用行、之后只做无锁读取，三者不成环。
// 结束时应用已禁用；签发后执行时 APP_DISABLED；UpdateApp 成功；app.disabled 审计的前值为禁用前最新的应用。
func t5DisableOwnerVsKeyVsUpdate(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	u := x.user(t, "t5-u", "")
	a := x.app(t, "t5-app", u, r.GetName())
	var updated *iamv1.App
	errs := x.race(t, t5HoldApp, []any{x.tenant, t2ID(t, a.GetName())},
		func() error {
			_, err := x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: u})
			return err
		},
		x.createKey(a.GetName()),
		func() error {
			var err error
			updated, err = x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
				App: &iamv1.App{Name: a.GetName(), Description: "新描述"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
			})
			return err
		})
	require.NoError(t, errs[0])
	require.NoError(t, errs[2])
	if errs[1] != nil {
		appITErr(t, errs[1], "APP_DISABLED", map[string]string{"app_id": t2ID(t, a.GetName()).String()})
	}
	got := x.getApp(t, a.GetName())
	assert.Equal(t, iamv1.App_STATE_DISABLED, got.GetState())
	assert.Equal(t, "新描述", got.GetDescription())
	assert.Zero(t, x.activeAppsOfDisabledOwners(t))

	var recs []*eventv1.AuditRecord
	for _, row := range deptOutbox(t, x.e, x.tenant) {
		rec := &eventv1.AuditRecord{}
		if row.Subject == "audit.iam.app.disabled" {
			require.NoError(t, proto.Unmarshal(row.Payload, rec))
			recs = append(recs, rec)
		}
	}
	require.Len(t, recs, 1)
	old := recs[0].GetOldValue().AsMap()
	assert.Equal(t, "STATE_ACTIVE", old["state"])
	if old["etag"] == updated.GetEtag() {
		assert.Equal(t, "新描述", old["description"], "UpdateApp 先执行：前值含新描述")
	} else {
		assert.Equal(t, a.GetEtag(), old["etag"], "UpdateApp 后执行：前值为创建时的应用")
		assert.Nil(t, old["description"])
	}
}

// t5UpdateRoleVsTransferOwner（第 3 例）：应用唯一的角色 R 为 device:*:read、SELF；A（iam:role:* + device:*:read，
// 本部门及下级 = D1）把 R 放宽为本部门及下级，B（iam:app:* + device:*:read，自定义 {D1, D2}）同时把应用负责人从 D1 的
// U 移交给 D2 的 V。两者都取租户级锁而串行：A 后执行时被授予者部门含不可见的 D2（check=data_scope、department=D2）；
// B 后执行时应用的数据范围已为本部门及下级，宽于 B 的自定义范围，在修改前判定即失败（check=target）。
func t5UpdateRoleVsTransferOwner(t *testing.T, x *t5Env) {
	root := x.dept(t, "总部", "", "")
	d1 := x.dept(t, "D1", root.GetName(), "")
	d2 := x.dept(t, "D2", root.GetName(), "")
	r, err := x.roles.CreateRole(x.padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "t5_r", DisplayName: "t5_r", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"device:*:read"},
	}})
	require.NoError(t, err)
	u := x.user(t, "t5-u", d1.GetName())
	v := x.user(t, "t5-v", d2.GetName())
	a := x.app(t, "t5-app", u, r.GetName())
	x.role(t, "t5_role_admin", "iam:role:*", "device:*:read")
	x.role(t, "t5_app_admin", "iam:app:*", "device:*:read")
	ca := x.caller(t, principal.ScopeOrgAndBelow, []string{d1.GetName()}, "t5_role_admin")
	cb := x.caller(t, principal.ScopeCustom, []string{d1.GetName(), d2.GetName()}, "t5_app_admin")

	errs := x.race(t, t5HoldTenant, []any{x.tenant},
		func() error {
			_, err := x.roles.UpdateRole(ca, &iamv1.UpdateRoleRequest{
				Role:       &iamv1.Role{Name: r.GetName(), DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"data_scope"}},
			})
			return err
		},
		func() error {
			_, err := x.apps.UpdateApp(cb, &iamv1.UpdateAppRequest{
				App: &iamv1.App{Name: a.GetName(), Owner: v}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"owner"}},
			})
			return err
		})
	gotRole, err := x.roles.GetRole(x.padm, &iamv1.GetRoleRequest{Name: r.GetName()})
	require.NoError(t, err)
	gotApp := x.getApp(t, a.GetName())
	switch {
	case errs[0] == nil && errs[1] != nil:
		appITErr(t, errs[1], "PERMISSION_NOT_GRANTABLE", map[string]string{"check": "target", "app_id": t2ID(t, a.GetName()).String()})
		assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, gotRole.GetDataScope())
		assert.Equal(t, u, gotApp.GetOwner())
	case errs[1] == nil && errs[0] != nil:
		appITErr(t, errs[0], "PERMISSION_NOT_GRANTABLE",
			map[string]string{"check": "data_scope", "department": t2ID(t, d2.GetName()).String()})
		assert.Equal(t, iamv1.DataScope_DATA_SCOPE_SELF, gotRole.GetDataScope())
		assert.Equal(t, v, gotApp.GetOwner())
	default:
		require.FailNow(t, "应恰好一方失败", "%v / %v", errs[0], errs[1])
	}
}

// t5EnableVsDisableOwner（第 4 例）：已禁用的应用（负责人 U 有效）被启用，同时 U 被禁用。两者都取租户级锁：启用先提交时
// 禁用 U 联动禁用应用；禁用先提交时启用看到负责人无效（PRECONDITION_FAILED）。结束时不存在「应用有效且负责人已禁用」。
func t5EnableVsDisableOwner(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	u := x.user(t, "t5-u", "")
	a := x.app(t, "t5-app", u, r.GetName())
	_, err := x.apps.DisableApp(x.padm, &iamv1.DisableAppRequest{Name: a.GetName()})
	require.NoError(t, err)

	errs := x.race(t, t5HoldTenant, []any{x.tenant},
		func() error {
			_, err := x.apps.EnableApp(x.padm, &iamv1.EnableAppRequest{Name: a.GetName()})
			return err
		},
		func() error {
			_, err := x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: u})
			return err
		})
	require.NoError(t, errs[1])
	if errs[0] != nil {
		appITErr(t, errs[0], "PRECONDITION_FAILED", map[string]string{"owner": u})
	}
	assert.Equal(t, iamv1.App_STATE_DISABLED, x.getApp(t, a.GetName()).GetState())
	assert.Zero(t, x.activeAppsOfDisabledOwners(t))
}

// t5CreateVsDisableOwner（第 5 例）：以 U 为负责人创建应用，同时禁用 U。创建先提交时应用被联动禁用；禁用先提交时创建
// 看到负责人无效（INVALID_ARGUMENT field.app.owner）。结束时不存在「应用有效且负责人已禁用」。
func t5CreateVsDisableOwner(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	u := x.user(t, "t5-u", "")
	errs := x.race(t, t5HoldTenant, []any{x.tenant},
		func() error {
			_, err := x.apps.CreateApp(x.padm, &iamv1.CreateAppRequest{App: &iamv1.App{
				DisplayName: "t5-app", Roles: []string{r.GetName()}, Owner: u,
			}})
			return err
		},
		func() error {
			_, err := x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: u})
			return err
		})
	require.NoError(t, errs[1])
	apps := x.count(t, "SELECT count(*) FROM app WHERE tenant_id = ?", x.tenant)
	if errs[0] != nil {
		appITErr(t, errs[0], "INVALID_ARGUMENT", map[string]string{"field.app.owner": "负责人须为有效用户"})
		assert.Zero(t, apps)
	} else {
		assert.Equal(t, int64(1), apps)
		assert.Equal(t, int64(1), x.count(t, "SELECT count(*) FROM app WHERE tenant_id = ? AND state = 'disabled'", x.tenant),
			"先创建时应用被联动禁用")
	}
	assert.Zero(t, x.activeAppsOfDisabledOwners(t))
}

// t5AddRoleVsDeleteRole（第 7 例）：给应用增加角色 R2 与删除 R2 同时进行。两者都取租户级锁、对 R2 分别 FOR KEY SHARE
// 与 FOR UPDATE：删除先提交时修改在锁内读不到角色（ROLE_NOT_FOUND），修改先提交时删除看到绑定（ROLE_IN_USE）；
// 任何情况下都不留下指向已删除角色的绑定。
func t5AddRoleVsDeleteRole(t *testing.T, x *t5Env) {
	r1 := x.role(t, "t5_r1", "device:*:read")
	r2 := x.role(t, "t5_r2", "device:thing:read")
	a := x.app(t, "t5-app", x.user(t, "t5-u", ""), r1.GetName())
	errs := x.race(t, t5HoldTenant, []any{x.tenant},
		func() error {
			_, err := x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
				App:        &iamv1.App{Name: a.GetName(), Roles: []string{r1.GetName(), r2.GetName()}},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"roles"}},
			})
			return err
		},
		func() error {
			_, err := x.roles.DeleteRole(x.padm, &iamv1.DeleteRoleRequest{Name: r2.GetName()})
			return err
		})
	got := x.getApp(t, a.GetName())
	switch {
	case errs[0] == nil && errs[1] != nil:
		assert.Equal(t, "ROLE_IN_USE", userITReason(errs[1]), "%v", errs[1])
		assert.ElementsMatch(t, []string{r1.GetName(), r2.GetName()}, got.GetRoles())
	case errs[1] == nil && errs[0] != nil:
		assert.Equal(t, "ROLE_NOT_FOUND", userITReason(errs[0]), "%v", errs[0])
		assert.Equal(t, []string{r1.GetName()}, got.GetRoles())
	default:
		require.FailNow(t, "应恰好一方失败", "%v / %v", errs[0], errs[1])
	}
	assert.Zero(t, x.count(t, `SELECT count(*) FROM role_binding b WHERE b.tenant_id = ?
AND NOT EXISTS (SELECT 1 FROM role r WHERE r.tenant_id = b.tenant_id AND r.id = b.role_id)`, x.tenant), "悬空绑定")
}

// t5TransferVsDisableNewOwner（第 9 例）：有效应用的负责人从 U 移交给 V，同时禁用 V。两者都取租户级锁：移交先提交时
// 禁用 V 联动禁用应用；禁用先提交时移交看到新负责人无效（INVALID_ARGUMENT field.app.owner），负责人仍为 U。
func t5TransferVsDisableNewOwner(t *testing.T, x *t5Env) {
	r := x.role(t, "t5_dev", "device:*:read")
	u, v := x.user(t, "t5-u", ""), x.user(t, "t5-v", "")
	a := x.app(t, "t5-app", u, r.GetName())
	errs := x.race(t, t5HoldTenant, []any{x.tenant},
		func() error {
			_, err := x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
				App: &iamv1.App{Name: a.GetName(), Owner: v}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"owner"}},
			})
			return err
		},
		func() error {
			_, err := x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: v})
			return err
		})
	require.NoError(t, errs[1])
	got := x.getApp(t, a.GetName())
	if errs[0] != nil {
		appITErr(t, errs[0], "INVALID_ARGUMENT", map[string]string{"field.app.owner": "负责人须为有效用户"})
		assert.Equal(t, u, got.GetOwner())
		assert.Equal(t, iamv1.App_STATE_ACTIVE, got.GetState())
	} else {
		assert.Equal(t, v, got.GetOwner())
		assert.Equal(t, iamv1.App_STATE_DISABLED, got.GetState(), "先移交时应用被联动禁用")
	}
	assert.Zero(t, x.activeAppsOfDisabledOwners(t))
}
