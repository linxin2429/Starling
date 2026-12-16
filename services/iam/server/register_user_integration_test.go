//go:build integration

package server

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// userITStrongPassword 满足默认口令策略。
const userITStrongPassword = "Str0ng-Secret!x"

// userITFixture 是 UserService 装配用例的数据准备（直接经 data 仓储写入角色与部门）。
type userITFixture struct {
	e      *testEnv
	tenant uuid.UUID
	tx     *data.Transactor
	d      *data.Data
}

func newUserITFixture(e *testEnv, tenant uuid.UUID) *userITFixture {
	d := data.New(e.db.App, clock.Real(), idgen.V7{})
	return &userITFixture{e: e, tenant: tenant, tx: data.NewTransactor(d), d: d}
}

// role 创建自定义角色（ALL 数据范围），返回 ID。
func (f *userITFixture) role(t *testing.T, code string, perms ...string) uuid.UUID {
	t.Helper()
	return f.insertRole(t, code, "", perms)
}

// templateRole 按平台目录创建引用模板的内置角色（code 与模板编码相同），返回 ID。
func (f *userITFixture) templateRole(t *testing.T, template string) uuid.UUID {
	t.Helper()
	cat, err := catalog.Load()
	require.NoError(t, err)
	tpl, ok := cat.Template(template)
	require.True(t, ok, template)
	return f.insertRole(t, template, template, tpl.Permissions)
}

func (f *userITFixture) insertRole(t *testing.T, code, template string, perms []string) uuid.UUID {
	t.Helper()
	now, id := time.Now().UTC(), uuid.Must(uuid.NewV7())
	err := f.tx.InTx(context.Background(), f.tenant, func(ctx context.Context) error {
		return data.NewRoleRepo(f.d).InsertRole(ctx, &biz.Role{
			ID: id, TenantID: f.tenant, Code: code, DisplayName: code, TemplateCode: template,
			DataScope: biz.DataScopeAll, Permissions: perms, Revision: 1, CreatedAt: now, UpdatedAt: now,
			CreatedBy: "system:test", UpdatedBy: "system:test",
		})
	})
	require.NoError(t, err)
	return id
}

// activeAdmins 返回租户内绑定系统管理员模板角色的有效用户数。
func (f *userITFixture) activeAdmins(t *testing.T) int64 {
	t.Helper()
	var n int64
	err := f.tx.InTx(context.Background(), f.tenant, func(ctx context.Context) error {
		var err error
		n, err = data.NewUserRepo(f.d).CountActiveUsersWithTemplate(ctx, f.tenant, biz.TemplateTenantAdmin)
		return err
	})
	require.NoError(t, err)
	return n
}

// loginState 返回与服务端使用相同 Valkey 与键哈希密钥的登录状态存储（准备与核对 lk / lf 键）。
func (f *userITFixture) loginState(t *testing.T) *data.LoginState {
	t.Helper()
	c, err := cache.Open(f.e.cfg.Cache, cache.WithName("user-it"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return data.NewLoginState(c, []byte(f.e.cfg.Login.KeyHashKey), []byte(f.e.cfg.Captcha.Key), clock.Real())
}

// department 创建根部门，返回 ID。
func (f *userITFixture) department(t *testing.T, name string) uuid.UUID {
	t.Helper()
	now, id := time.Now().UTC(), uuid.Must(uuid.NewV7())
	err := f.tx.InTx(context.Background(), f.tenant, func(ctx context.Context) error {
		return data.NewDepartmentRepo(f.d).InsertDepartment(ctx, &biz.Department{
			ID: id, TenantID: f.tenant, Kind: biz.DepartmentKindDepartment, DisplayName: name,
			Path: biz.ChildDepartmentPath("", id), Depth: 1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			CreatedBy: "system:test", UpdatedBy: "system:test",
		})
	})
	require.NoError(t, err)
	return id
}

// lock 模拟认证流程写入的库内锁定（锁定 10 分钟、失败 5 次）。
func (f *userITFixture) lock(t *testing.T, id uuid.UUID) {
	t.Helper()
	ctx := db.WithTenant(context.Background(), f.tenant.String())
	err := f.e.db.App.InTx(ctx, func(ctx context.Context) error {
		return f.e.db.App.Conn(ctx).Exec(`UPDATE iam_user SET locked_until = now() + interval '10 minutes',
failed_login_count = 5, failed_window_start = now() WHERE tenant_id = ? AND id = ?`, f.tenant, id).Error
	})
	require.NoError(t, err)
}

// outboxSubjects 返回该租户写入 outbox 的 subject 计数。
func (f *userITFixture) outboxSubjects(t *testing.T) map[string]int {
	t.Helper()
	rows, err := f.e.db.App.Conn(context.Background()).
		Raw("SELECT subject, count(*) FROM mq_outbox WHERE tenant_id = ? GROUP BY subject", f.tenant).Rows()
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var (
			subject string
			n       int
		)
		require.NoError(t, rows.Scan(&subject, &n))
		out[subject] = n
	}
	require.NoError(t, rows.Err())
	return out
}

// userITCode 返回 gRPC 错误的规范错误码（nil 返回 OK）。
func userITCode(err error) errorx.Code {
	if err == nil {
		return errorx.CodeOK
	}
	return errorx.CodeOf(grpcx.FromError(err))
}

// userITReason 返回 gRPC 错误的 reason（nil 返回空串）。
func userITReason(err error) string {
	if err == nil {
		return ""
	}
	return errorx.ReasonOf(grpcx.FromError(err))
}

// userITRPC 是鉴权矩阵中的一个 RPC：以最小合法请求调用（鉴权失败时不会执行到业务逻辑）。
type userITRPC struct {
	name string
	// write 为写方法（应用主体不可调用）；byID 为按资源名访问单个用户的方法。
	write, byID bool
	call        func(ctx context.Context) error
}

// userITRPCs 返回 UserService 全部 13 个 RPC；name 为目标用户。
func userITRPCs(c iamv1.UserServiceClient, name string) []userITRPC {
	mask := &fieldmaskpb.FieldMask{Paths: []string{"display_name"}}
	return []userITRPC{
		{name: "GetUser", byID: true, call: func(ctx context.Context) error {
			_, err := c.GetUser(ctx, &iamv1.GetUserRequest{Name: name})
			return err
		}},
		{name: "ListUsers", call: func(ctx context.Context) error {
			_, err := c.ListUsers(ctx, &iamv1.ListUsersRequest{})
			return err
		}},
		{name: "BatchGetUsers", call: func(ctx context.Context) error {
			_, err := c.BatchGetUsers(ctx, &iamv1.BatchGetUsersRequest{Names: []string{name}})
			return err
		}},
		{name: "CreateUser", write: true, call: func(ctx context.Context) error {
			_, err := c.CreateUser(ctx, &iamv1.CreateUserRequest{User: &iamv1.User{Username: "matrix"}})
			return err
		}},
		{name: "BatchCreateUsers", write: true, call: func(ctx context.Context) error {
			_, err := c.BatchCreateUsers(ctx, &iamv1.BatchCreateUsersRequest{
				Requests: []*iamv1.CreateUserRequest{{User: &iamv1.User{Username: "matrix"}}},
			})
			return err
		}},
		{name: "UpdateUser", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.UpdateUser(ctx, &iamv1.UpdateUserRequest{
				User: &iamv1.User{Name: name, DisplayName: "matrix"}, UpdateMask: mask,
			})
			return err
		}},
		{name: "DeleteUser", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.DeleteUser(ctx, &iamv1.DeleteUserRequest{Name: name})
			return err
		}},
		{name: "DisableUser", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.DisableUser(ctx, &iamv1.DisableUserRequest{Name: name})
			return err
		}},
		{name: "EnableUser", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.EnableUser(ctx, &iamv1.EnableUserRequest{Name: name})
			return err
		}},
		{name: "ResetUserPassword", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.ResetUserPassword(ctx, &iamv1.ResetUserPasswordRequest{
				Name: name, NewPassword: userITStrongPassword,
			})
			return err
		}},
		{name: "UnlockUser", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.UnlockUser(ctx, &iamv1.UnlockUserRequest{Name: name})
			return err
		}},
		{name: "ForceLogoutUser", write: true, byID: true, call: func(ctx context.Context) error {
			_, err := c.ForceLogoutUser(ctx, &iamv1.ForceLogoutUserRequest{Name: name})
			return err
		}},
		{name: "AssignUserRoles", write: true, byID: true, call: func(ctx context.Context) error {
			// 不带角色：角色按租户读取，跨租户时会先于用户返回 ROLE_NOT_FOUND。
			_, err := c.AssignUserRoles(ctx, &iamv1.AssignUserRolesRequest{Name: name})
			return err
		}},
	}
}

// userITLastAdminRace 验证「最后一个系统管理员」在并发下不会丢失（设计第 5.3、17 节）：两个系统管理员被同时禁用、
// 或同时被删除与移除角色时，租户级锁使两个事务串行，恰好一个成功、另一个返回 USER_PROTECTED，且没有死锁。
func userITLastAdminRace(t *testing.T, e *testEnv, client iamv1.UserServiceClient) {
	t.Helper()
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	f := newUserITFixture(e, tenant)
	adminRole := f.templateRole(t, biz.TemplateTenantAdmin)
	// 平台超级管理员代租户操作（豁免可管理性判定，本身不计入系统管理员）。
	padm := withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(),
	}))
	newAdmin := func(username string) string {
		u, err := client.CreateUser(padm, &iamv1.CreateUserRequest{User: &iamv1.User{
			Username: username, Roles: []string{"roles/" + adminRole.String()},
		}})
		require.NoError(t, err)
		return u.GetName()
	}
	// race 让 calls 同时进入临界区：先在测试事务中锁住目标用户行，等所有请求都在数据库上等锁（用户行或租户级锁）
	// 后再释放，使两个事务在同一时刻继续执行。没有租户级锁时两者会同时读到「2 个系统管理员」并都成功。
	race := func(names []string, calls ...func() error) []error {
		ids := make([]uuid.UUID, len(names))
		for i, n := range names {
			ids[i] = uuid.MustParse(strings.TrimPrefix(n, "users/"))
		}
		locked, release, held := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			held <- e.db.App.InTx(db.WithTenant(context.Background(), tenant.String()), func(ctx context.Context) error {
				err := e.db.App.Conn(ctx).Exec("SELECT id FROM iam_user WHERE tenant_id = ? AND id IN ? FOR UPDATE",
					tenant, ids).Error
				close(locked)
				if err != nil {
					return err
				}
				<-release
				return nil
			})
		}()
		<-locked
		errs := make([]error, len(calls))
		var wg sync.WaitGroup
		for i, call := range calls {
			wg.Go(func() { errs[i] = call() })
		}
		require.Eventually(t, func() bool {
			var n int
			err := e.db.App.Conn(context.Background()).Raw(`SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&n).Error
			return err == nil && n >= len(calls)
		}, 10*time.Second, 10*time.Millisecond, "请求未进入等锁状态")
		close(release)
		require.NoError(t, <-held)
		wg.Wait()
		return errs
	}
	assertOneWins := func(errs []error) {
		t.Helper()
		var ok, protected int
		for _, err := range errs {
			switch {
			case err == nil:
				ok++
			case userITReason(err) == "USER_PROTECTED":
				protected++
			default:
				t.Errorf("意外的错误: %v", err)
			}
		}
		assert.Equal(t, 1, ok, "恰好一个成功")
		assert.Equal(t, 1, protected, "另一个因最后一个系统管理员被拒")
		assert.Equal(t, int64(1), f.activeAdmins(t), "始终保留一个有效系统管理员")
	}

	a, b := newAdmin("admin-a"), newAdmin("admin-b")
	require.Equal(t, int64(2), f.activeAdmins(t))
	assertOneWins(race([]string{a, b},
		func() error { _, err := client.DisableUser(padm, &iamv1.DisableUserRequest{Name: a}); return err },
		func() error { _, err := client.DisableUser(padm, &iamv1.DisableUserRequest{Name: b}); return err },
	))

	// 恢复为两个系统管理员：启用被禁用的一方（启用不需要租户级锁）。
	for _, n := range []string{a, b} {
		_, err := client.EnableUser(padm, &iamv1.EnableUserRequest{Name: n})
		require.NoError(t, err)
	}
	require.Equal(t, int64(2), f.activeAdmins(t))
	assertOneWins(race([]string{a, b},
		func() error { _, err := client.DeleteUser(padm, &iamv1.DeleteUserRequest{Name: a}); return err },
		func() error {
			_, err := client.AssignUserRoles(padm, &iamv1.AssignUserRolesRequest{Name: b})
			return err
		},
	))
}

func TestRegisterUserService(t *testing.T) {
	e := startServer(t)
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	other := e.db.CreateTenant(t, testutil.TenantSpec{})
	f := newUserITFixture(e, tenant)
	f.role(t, "user_admin", "iam:*:*", "device:*:*")
	f.role(t, "user_reader", "iam:user:read")
	ops := f.role(t, "ops", "device:thing:read")
	viewer := f.role(t, "viewer", "iam:user:read")
	dept := f.department(t, "研发部")

	client := iamv1.NewUserServiceClient(e.conn)
	adminID := uuid.Must(uuid.NewV7())
	admin := withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: adminID.String(), TenantID: tenant.String(), Roles: []string{"user_admin"},
		DataScope: principal.ScopeAll,
	}))
	ctx := admin

	// 创建：登录名小写、默认需改密、PII 掩码返回、口令不回显。
	created, err := client.CreateUser(ctx, &iamv1.CreateUserRequest{User: &iamv1.User{
		Username: "zhang", DisplayName: "张三", Email: "zhang@example.com", Phone: "+8613800001234",
		Department: "departments/" + dept.String(), Roles: []string{"roles/" + ops.String()},
		Password: userITStrongPassword,
	}, RequestId: uuid.NewString()})
	require.NoError(t, err)
	assert.Equal(t, "z***@example.com", created.GetEmail())
	assert.Equal(t, "+86*******1234", created.GetPhone())
	assert.True(t, created.GetPasswordChangeRequired())
	assert.Empty(t, created.GetPassword())
	assert.Equal(t, []string{"roles/" + ops.String()}, created.GetRoles())
	name := created.GetName()

	// 登录名重复。
	_, err = client.CreateUser(ctx, &iamv1.CreateUserRequest{User: &iamv1.User{Username: "zhang"}})
	assert.Equal(t, "USERNAME_DUPLICATED", userITReason(err))
	// 弱口令。
	_, err = client.CreateUser(ctx, &iamv1.CreateUserRequest{User: &iamv1.User{Username: "weak", Password: "password"}})
	assert.Equal(t, "PASSWORD_POLICY_VIOLATED", userITReason(err))

	// 读取、列表、批量读取。
	got, err := client.GetUser(ctx, &iamv1.GetUserRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, "z***@example.com", got.GetEmail())
	assert.Equal(t, created.GetEtag(), got.GetEtag())
	list, err := client.ListUsers(ctx, &iamv1.ListUsersRequest{
		Filter: `username = "ZH*" department = "departments/` + dept.String() + `"`, OrderBy: "username",
	})
	require.NoError(t, err)
	require.Len(t, list.GetUsers(), 1)
	assert.Equal(t, int32(1), list.GetTotalSize())
	batch, err := client.BatchGetUsers(ctx, &iamv1.BatchGetUsersRequest{
		Names: []string{"users/" + uuid.NewString(), name},
	})
	require.NoError(t, err)
	require.Len(t, batch.GetUsers(), 1)

	// 修改：只改邮箱（另一 PII 字段保留），etag 校验。
	updated, err := client.UpdateUser(ctx, &iamv1.UpdateUserRequest{
		User:       &iamv1.User{Name: name, Email: "z2@example.org", Etag: got.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"email"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "z***@example.org", updated.GetEmail())
	assert.Equal(t, "+86*******1234", updated.GetPhone())
	assert.NotEqual(t, got.GetEtag(), updated.GetEtag())
	_, err = client.UpdateUser(ctx, &iamv1.UpdateUserRequest{
		User:       &iamv1.User{Name: name, DisplayName: "x", Etag: got.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	assert.Equal(t, errorx.CodeAborted, userITCode(err))
	moved, err := client.UpdateUser(ctx, &iamv1.UpdateUserRequest{
		User: &iamv1.User{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"department"}},
	})
	require.NoError(t, err)
	assert.Empty(t, moved.GetDepartment())

	// 分配角色、禁用（幂等）、启用、重置口令、解锁、强制下线。
	assigned, err := client.AssignUserRoles(ctx, &iamv1.AssignUserRolesRequest{
		Name: name, Roles: []string{"roles/" + ops.String(), "roles/" + viewer.String()},
	})
	require.NoError(t, err)
	assert.Len(t, assigned.GetRoles(), 2)
	_, err = client.AssignUserRoles(ctx, &iamv1.AssignUserRolesRequest{
		Name: name, Roles: []string{"roles/" + uuid.NewString()},
	})
	assert.Equal(t, "ROLE_NOT_FOUND", userITReason(err))
	disabled, err := client.DisableUser(ctx, &iamv1.DisableUserRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, iamv1.User_STATE_DISABLED, disabled.GetState())
	again, err := client.DisableUser(ctx, &iamv1.DisableUserRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, disabled.GetEtag(), again.GetEtag(), "幂等禁用不递增 revision")
	enabled, err := client.EnableUser(ctx, &iamv1.EnableUserRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, iamv1.User_STATE_ACTIVE, enabled.GetState())
	_, err = client.ResetUserPassword(ctx, &iamv1.ResetUserPasswordRequest{Name: name, NewPassword: "password123"})
	assert.Equal(t, "PASSWORD_POLICY_VIOLATED", userITReason(err), "弱口令")
	_, err = client.ResetUserPassword(ctx, &iamv1.ResetUserPasswordRequest{Name: name, NewPassword: "An0ther-Secret!y"})
	require.NoError(t, err)
	_, err = client.UnlockUser(ctx, &iamv1.UnlockUserRequest{Name: name})
	require.NoError(t, err, "未锁定时幂等")
	f.lock(t, uuid.MustParse(name[len("users/"):]))
	locked, err := client.GetUser(ctx, &iamv1.GetUserRequest{Name: name})
	require.NoError(t, err)
	assert.True(t, locked.GetLocked())
	// Valkey 中的锁标记与失败计数（认证流程写入），解锁后应被删除。
	ls := f.loginState(t)
	sub := biz.LoginSubject{TenantID: tenant, Username: "zhang"}
	require.NoError(t, ls.Lock(ctx, sub, time.Now().Add(10*time.Minute)))
	_, err = ls.AddFailure(ctx, sub, time.Minute)
	require.NoError(t, err)
	unlocked, err := client.UnlockUser(ctx, &iamv1.UnlockUserRequest{Name: name})
	require.NoError(t, err)
	assert.False(t, unlocked.GetLocked())
	assert.Equal(t, locked.GetEtag(), unlocked.GetEtag(), "解锁不递增 revision")
	_, lk, err := ls.LockedUntil(ctx, sub)
	require.NoError(t, err)
	assert.False(t, lk, "lk 键已删除")
	failures, err := ls.Failures(ctx, sub)
	require.NoError(t, err)
	assert.Zero(t, failures, "lf 键已删除")
	out, err := client.ForceLogoutUser(ctx, &iamv1.ForceLogoutUserRequest{Name: name})
	require.NoError(t, err)
	assert.Zero(t, out.GetRevokedSessionCount())

	// 批量创建（随机初始口令）。
	bc, err := client.BatchCreateUsers(ctx, &iamv1.BatchCreateUsersRequest{Requests: []*iamv1.CreateUserRequest{
		{User: &iamv1.User{Username: "a1"}}, {User: &iamv1.User{Username: "b2"}},
	}})
	require.NoError(t, err)
	require.Len(t, bc.GetUsers(), 2)
	_, err = client.BatchCreateUsers(ctx, &iamv1.BatchCreateUsersRequest{Requests: []*iamv1.CreateUserRequest{
		{User: &iamv1.User{Username: "c3"}}, {User: &iamv1.User{Username: "a1"}},
	}})
	assert.Equal(t, "USERNAME_DUPLICATED", userITReason(err), "任一失败则全部不创建")
	list, err = client.ListUsers(ctx, &iamv1.ListUsersRequest{Filter: `username = "c3"`})
	require.NoError(t, err)
	assert.Empty(t, list.GetUsers())

	rpcs := userITRPCs(client, name)

	t.Run("鉴权", func(t *testing.T) {
		// 每个 RPC：匿名被拒；服务主体被拒；没有该方法权限码的用户被拒；应用主体只能调用读方法。
		noPerm := withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(), Roles: []string{"ops"},
			DataScope: principal.ScopeAll,
		}))
		app := withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeApp, ID: uuid.NewString(), TenantID: tenant.String(), Roles: []string{"user_admin"},
			Scopes: []string{"*"}, DataScope: principal.ScopeAll,
		}))
		svc := withToken(e.device.token(t, &principal.Principal{Type: principal.TypeService, ID: "device"}))
		for _, rpc := range rpcs {
			assert.Equal(t, errorx.CodeUnauthenticated, userITCode(rpc.call(context.Background())), "匿名 %s", rpc.name)
			assert.Equal(t, errorx.CodePermissionDenied, userITCode(rpc.call(svc)), "服务主体 %s", rpc.name)
			assert.Equal(t, errorx.CodePermissionDenied, userITCode(rpc.call(noPerm)), "缺权限码 %s", rpc.name)
			want := errorx.CodePermissionDenied
			if !rpc.write {
				want = errorx.CodeOK
			}
			assert.Equal(t, want, userITCode(rpc.call(app)), "应用主体 %s", rpc.name)
		}

		reader := withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(), Roles: []string{"user_reader"},
			DataScope: principal.ScopeAll,
		}))
		_, err := client.GetUser(reader, &iamv1.GetUserRequest{Name: name})
		require.NoError(t, err)
		_, err = client.CreateUser(reader, &iamv1.CreateUserRequest{User: &iamv1.User{Username: "nope"}})
		assert.Equal(t, errorx.CodePermissionDenied, userITCode(err), "只有读权限码")

		// 同租户的部门类调用方看不到其他部门与未分配部门的用户（BOLA），列表同样被过滤。
		scoped := withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(), Roles: []string{"user_reader"},
			DataScope: principal.ScopeOrg, OrgIDs: []string{dept.String()},
		}))
		_, err = client.GetUser(scoped, &iamv1.GetUserRequest{Name: name})
		assert.Equal(t, "USER_NOT_FOUND", userITReason(err))
		list, err := client.ListUsers(scoped, &iamv1.ListUsersRequest{})
		require.NoError(t, err)
		assert.Empty(t, list.GetUsers())
		assert.Zero(t, list.GetTotalSize())
	})

	t.Run("跨租户 BOLA", func(t *testing.T) {
		// 另一租户的平台超级管理员（豁免可管理性判定）按 ID 访问本租户用户：每个按 ID 的方法都返回 USER_NOT_FOUND。
		padm := roleITPadm(t, e, other)
		for _, rpc := range rpcs {
			if !rpc.byID {
				continue
			}
			assert.Equal(t, "USER_NOT_FOUND", userITReason(rpc.call(padm)), rpc.name)
		}
		// 创建时关联的角色和部门也按目标租户解析，批量请求不得留下合法项。
		_, err := client.CreateUser(padm, &iamv1.CreateUserRequest{User: &iamv1.User{
			Username: "foreign-role", Roles: []string{"roles/" + ops.String()},
		}})
		roleITAssertErr(t, err, biz.ErrRoleNotFound, nil)
		_, err = client.BatchCreateUsers(padm, &iamv1.BatchCreateUsersRequest{Requests: []*iamv1.CreateUserRequest{
			{User: &iamv1.User{Username: "local-user"}},
			{User: &iamv1.User{Username: "foreign-dept", Department: "departments/" + dept.String()}},
		}})
		roleITAssertErr(t, err, biz.ErrDepartmentNotFound, nil)
		list, err := client.ListUsers(padm, &iamv1.ListUsersRequest{})
		require.NoError(t, err)
		assert.Empty(t, list.GetUsers())
		assert.Zero(t, list.GetTotalSize())
		batch, err := client.BatchGetUsers(padm, &iamv1.BatchGetUsersRequest{Names: []string{name}})
		require.NoError(t, err)
		assert.Empty(t, batch.GetUsers())
	})

	t.Run("最后一个系统管理员并发", func(t *testing.T) {
		userITLastAdminRace(t, e, client)
	})

	// 删除：之后读取为 NOT_FOUND，登录名可复用。
	_, err = client.DeleteUser(ctx, &iamv1.DeleteUserRequest{Name: name, Etag: `"999"`})
	assert.Equal(t, errorx.CodeAborted, userITCode(err))
	_, err = client.DeleteUser(ctx, &iamv1.DeleteUserRequest{Name: name})
	require.NoError(t, err)
	_, err = client.GetUser(ctx, &iamv1.GetUserRequest{Name: name})
	assert.Equal(t, "USER_NOT_FOUND", userITReason(err))
	_, err = client.CreateUser(ctx, &iamv1.CreateUserRequest{User: &iamv1.User{Username: "zhang"}})
	require.NoError(t, err)

	// 审计与事件同事务写入 outbox（幂等禁用不重复记录）。
	subjects := f.outboxSubjects(t)
	for subject, want := range map[string]int{
		"audit.iam.user.created":          4,
		"audit.iam.user.updated":          2,
		"audit.iam.user.roles_assigned":   1,
		"audit.iam.user.disabled":         1,
		"audit.iam.user.enabled":          1,
		"audit.iam.user.password_reset":   1,
		"audit.iam.user.deleted":          1,
		"dom.iam.user.created":            4,
		"dom.iam.user.deleted":            1,
		"dom.iam.token.revoked":           2, // 调部门、分配角色（没有会话时吊销不发事件）
		"audit.iam.user.force_logged_out": 0,
		"audit.iam.user.unlocked":         1, // 未锁定时的解锁不审计
	} {
		assert.Equal(t, want, subjects[subject], subject)
	}
}
