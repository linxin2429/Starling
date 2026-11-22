//go:build integration

package server

import (
	"bufio"
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// TestT2Concurrency 覆盖设计第 5.3、17 节的 T2 并发用例：写事务交错时恰好一方成功、不留下违反约束的数据，
// 只读快照不产生「旧结果 + 新版本」；每个用例结束时断言业务连接池没有发生 40P01 / 40001 重试。
// 「并发禁用两个系统管理员」已由 TestRegisterUserService 的 userITLastAdminRace 覆盖。
func TestT2Concurrency(t *testing.T) {
	e := startServer(t)
	cases := []struct {
		name string
		run  func(t *testing.T, x *t2Env)
	}{
		{"并发互相移动部门不成环", t2MoveNoCycle},
		{"DeleteRole 与 AssignUserRoles 交错不留悬空绑定", t2DeleteRoleVsAssign},
		{"DeleteDepartment 与调入用户交错不留孤儿用户", t2DeleteDepartmentVsUpdateUser},
		{"MoveDepartment 与 ExpandDepartments 交错", t2MoveVsExpand},
		{"UpdateRole 与 ResolveRolePermissions 交错", t2UpdateRoleVsResolve},
		{"删除部门负责人清空负责人并审计", t2DeleteLeader},
		{"删除用户与设为部门负责人交错", t2DeleteUserVsSetLeader},
		{"UpdateRole 数据范围与 UpdateUser 调部门交错", t2UpdateRoleVsMoveUser},
		{"BatchCreateUsers 登录名重叠且顺序相反", t2BatchCreateOverlap},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := t2TxMetrics(t, e)
			c.run(t, newT2Env(t, e))
			after := t2TxMetrics(t, e)
			require.Greater(t, after.txs, before.txs, "事务指标应随本用例的请求增加")
			assert.Zero(t, after.retries-before.retries, "按锁顺序执行时不应发生死锁或序列化失败重试")
		})
	}
}

// t2Env 是一个用例的独立租户与客户端；padm 为平台超级管理员代租户操作（豁免可管理性判定）。
type t2Env struct {
	e      *testEnv
	tenant uuid.UUID
	padm   context.Context
	depts  iamv1.DepartmentServiceClient
	roles  iamv1.RoleServiceClient
	users  iamv1.UserServiceClient
}

func newT2Env(t *testing.T, e *testEnv) *t2Env {
	t.Helper()
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	return &t2Env{
		e: e, tenant: tenant, padm: roleITPadm(t, e, tenant),
		depts: iamv1.NewDepartmentServiceClient(e.conn),
		roles: iamv1.NewRoleServiceClient(e.conn),
		users: iamv1.NewUserServiceClient(e.conn),
	}
}

// t2ID 取资源名中的 UUID。
func t2ID(t *testing.T, name string) uuid.UUID {
	t.Helper()
	return uuid.MustParse(name[strings.IndexByte(name, '/')+1:])
}

func (x *t2Env) dept(t *testing.T, name, parent, leader string) *iamv1.Department {
	t.Helper()
	d, err := x.depts.CreateDepartment(x.padm, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{DisplayName: name, Parent: parent, Leader: leader},
	})
	require.NoError(t, err)
	return d
}

func (x *t2Env) user(t *testing.T, username, dept string, roles ...string) string {
	t.Helper()
	u, err := x.users.CreateUser(x.padm, &iamv1.CreateUserRequest{User: &iamv1.User{
		Username: username, Department: dept, Roles: roles,
	}})
	require.NoError(t, err)
	return u.GetName()
}

func (x *t2Env) role(t *testing.T, code string, perms ...string) *iamv1.Role {
	t.Helper()
	r, err := x.roles.CreateRole(x.padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: code, DisplayName: code, DataScope: iamv1.DataScope_DATA_SCOPE_ALL, Permissions: perms,
	}})
	require.NoError(t, err)
	return r
}

// count 在本租户事务中执行返回单个计数的查询。
func (x *t2Env) count(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	err := x.e.db.App.InTx(db.WithTenant(context.Background(), x.tenant.String()), func(ctx context.Context) error {
		return x.e.db.App.Conn(ctx).Raw(sql, args...).Row().Scan(&n)
	})
	require.NoError(t, err)
	return n
}

// race 让 calls 在同一时刻竞争：测试事务先执行 holdSQL 取得行锁，等所有请求都在数据库上等锁（被持有的行或
// 彼此之间的租户级锁）后再提交，使各请求的事务同时继续执行。返回各请求的错误（与 calls 同序）。
func (x *t2Env) race(t *testing.T, holdSQL string, holdArgs []any, calls ...func() error) []error {
	t.Helper()
	locked, held := make(chan struct{}), make(chan error, 1)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce) // 断言提前失败时也结束持锁事务，连接池才能关闭
	go func() {
		held <- x.e.db.App.InTx(db.WithTenant(context.Background(), x.tenant.String()), func(ctx context.Context) error {
			if err := x.e.db.App.Conn(ctx).Exec(holdSQL, holdArgs...).Error; err != nil {
				return err
			}
			close(locked)
			<-release
			return nil
		})
	}()
	select {
	case <-locked:
	case err := <-held:
		require.FailNow(t, "持锁事务提前结束", "%v", err)
	}
	errs := make([]error, len(calls))
	var wg sync.WaitGroup
	for i, call := range calls {
		wg.Go(func() { errs[i] = call() })
	}
	require.Eventually(t, func() bool {
		var n int
		err := x.e.db.App.Conn(context.Background()).Raw(`SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Row().Scan(&n)
		return err == nil && n >= len(calls)
	}, 10*time.Second, 10*time.Millisecond, "请求未进入等锁状态")
	releaseOnce()
	require.NoError(t, <-held)
	wg.Wait()
	return errs
}

// t2TxStats 是 iam 业务连接池（pool="postgres"）的事务指标快照。
type t2TxStats struct {
	// txs 为 InTx 事务数（iot_db_tx_duration_seconds_count），用于确认指标随本用例的请求变化。
	txs float64
	// retries 为因 40001 / 40P01 重试事务的累计次数（iot_db_tx_retries_total，各 sqlstate 之和）。
	retries float64
}

// t2TxMetrics 从 iam 管理端口的 /metrics 读取业务连接池的事务指标。
func t2TxMetrics(t *testing.T, e *testEnv) t2TxStats {
	t.Helper()
	resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	const pool = `pool="postgres"`
	var (
		s        t2TxStats
		exported bool
	)
	value := func(line string) float64 {
		v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
		require.NoError(t, err, line)
		return v
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.Contains(line, pool) {
			continue
		}
		switch {
		case strings.HasPrefix(line, "iot_db_tx_duration_seconds_count{"):
			s.txs, exported = value(line), true
		case strings.HasPrefix(line, "iot_db_tx_retries_total{"):
			s.retries += value(line)
		}
	}
	require.NoError(t, sc.Err())
	require.True(t, exported, "未找到业务连接池的事务指标")
	return s
}

// t2MoveNoCycle：A 移到 B 下与 B 移到 A 下同时进行。租户级锁使两个移动串行，后执行的一方在锁内看到对方已移动，
// 返回 DEPARTMENT_TREE_INVALID；树中每个部门的路径、层级与上级一致，不成环。
func t2MoveNoCycle(t *testing.T, x *t2Env) {
	root := x.dept(t, "总部", "", "")
	a := x.dept(t, "A", root.GetName(), "")
	b := x.dept(t, "B", root.GetName(), "")
	move := func(name, parent string) func() error {
		return func() error {
			_, err := x.depts.MoveDepartment(x.padm, &iamv1.MoveDepartmentRequest{Name: name, Parent: parent})
			return err
		}
	}
	errs := x.race(t, "SELECT id FROM department WHERE tenant_id = ? AND id IN ? FOR UPDATE",
		[]any{x.tenant, []uuid.UUID{t2ID(t, a.GetName()), t2ID(t, b.GetName())}},
		move(a.GetName(), b.GetName()), move(b.GetName(), a.GetName()))
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		assert.Equal(t, "DEPARTMENT_TREE_INVALID", userITReason(err), "%v", err)
	}
	require.Equal(t, 1, ok, "恰好一个移动成功")

	gotA, err := x.depts.GetDepartment(x.padm, &iamv1.GetDepartmentRequest{Name: a.GetName()})
	require.NoError(t, err)
	gotB, err := x.depts.GetDepartment(x.padm, &iamv1.GetDepartmentRequest{Name: b.GetName()})
	require.NoError(t, err)
	aUnderB, bUnderA := gotA.GetParent() == b.GetName(), gotB.GetParent() == a.GetName()
	assert.NotEqual(t, aUnderB, bUnderA, "恰好一个成为另一个的下级")
	if errs[0] == nil {
		assert.True(t, aUnderB)
		assert.Equal(t, []string{root.GetName(), b.GetName()}, gotA.GetAncestors())
	} else {
		assert.True(t, bUnderA)
		assert.Equal(t, []string{root.GetName(), a.GetName()}, gotB.GetAncestors())
	}
	// 全树一致：根部门层级为 1；其他部门的上级存在，路径以上级路径为前缀并以自身 ID 结尾，层级为上级 + 1。
	assert.Zero(t, x.count(t, `SELECT count(*) FROM department c
LEFT JOIN department p ON p.tenant_id = c.tenant_id AND p.id = c.parent_id
WHERE c.tenant_id = ? AND (
  (c.parent_id IS NULL AND (c.depth <> 1 OR c.path <> '/' || replace(c.id::text, '-', '') || '/'))
  OR (c.parent_id IS NOT NULL AND (p.id IS NULL OR c.depth <> p.depth + 1
      OR c.path <> p.path || replace(c.id::text, '-', '') || '/')))`, x.tenant), "部门树不一致")
}

// t2DeleteRoleVsAssign：删除角色与把该角色分配给用户同时进行。两者都取租户级锁、对角色行分别 FOR UPDATE 与
// FOR KEY SHARE：删除先提交时分配在锁内读不到角色（ROLE_NOT_FOUND），分配先提交时删除看到绑定（ROLE_IN_USE）；
// 任何情况下都不留下指向已删除角色的绑定。
func t2DeleteRoleVsAssign(t *testing.T, x *t2Env) {
	r := x.role(t, "t2_ops", "device:thing:read")
	u := x.user(t, "t2-bob", "")
	errs := x.race(t, "SELECT id FROM role WHERE tenant_id = ? AND id = ? FOR UPDATE",
		[]any{x.tenant, t2ID(t, r.GetName())},
		func() error {
			_, err := x.roles.DeleteRole(x.padm, &iamv1.DeleteRoleRequest{Name: r.GetName()})
			return err
		},
		func() error {
			_, err := x.users.AssignUserRoles(x.padm, &iamv1.AssignUserRolesRequest{Name: u, Roles: []string{r.GetName()}})
			return err
		})
	got, err := x.users.GetUser(x.padm, &iamv1.GetUserRequest{Name: u})
	require.NoError(t, err)
	switch {
	case errs[0] == nil:
		assert.Equal(t, "ROLE_NOT_FOUND", userITReason(errs[1]), "%v", errs[1])
		assert.Empty(t, got.GetRoles())
	case errs[1] == nil:
		assert.Equal(t, "ROLE_IN_USE", userITReason(errs[0]), "%v", errs[0])
		assert.Equal(t, []string{r.GetName()}, got.GetRoles())
	default:
		require.FailNow(t, "两个请求都失败", "%v / %v", errs[0], errs[1])
	}
	assert.Zero(t, x.count(t, `SELECT count(*) FROM role_binding b WHERE b.tenant_id = ?
AND NOT EXISTS (SELECT 1 FROM role r WHERE r.tenant_id = b.tenant_id AND r.id = b.role_id)`, x.tenant), "悬空绑定")
}

// t2DeleteDepartmentVsUpdateUser：删除部门与把用户调入该部门同时进行。删除对部门行 FOR UPDATE、调入对部门行
// FOR KEY SHARE：删除先提交时调入在锁内读不到部门（DEPARTMENT_NOT_FOUND），调入先提交时删除看到成员
// （DEPARTMENT_NOT_EMPTY）；任何情况下都没有挂在已删除部门上的用户。
func t2DeleteDepartmentVsUpdateUser(t *testing.T, x *t2Env) {
	root := x.dept(t, "总部", "", "")
	target := x.dept(t, "待删", root.GetName(), "")
	u := x.user(t, "t2-carol", root.GetName())
	errs := x.race(t, "SELECT id FROM department WHERE tenant_id = ? AND id = ? FOR UPDATE",
		[]any{x.tenant, t2ID(t, target.GetName())},
		func() error {
			_, err := x.depts.DeleteDepartment(x.padm, &iamv1.DeleteDepartmentRequest{Name: target.GetName()})
			return err
		},
		func() error {
			_, err := x.users.UpdateUser(x.padm, &iamv1.UpdateUserRequest{
				User:       &iamv1.User{Name: u, Department: target.GetName()},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"department"}},
			})
			return err
		})
	got, err := x.users.GetUser(x.padm, &iamv1.GetUserRequest{Name: u})
	require.NoError(t, err)
	switch {
	case errs[0] == nil:
		assert.Equal(t, "DEPARTMENT_NOT_FOUND", userITReason(errs[1]), "%v", errs[1])
		assert.Equal(t, root.GetName(), got.GetDepartment())
	case errs[1] == nil:
		assert.Equal(t, "DEPARTMENT_NOT_EMPTY", userITReason(errs[0]), "%v", errs[0])
		assert.Equal(t, target.GetName(), got.GetDepartment())
	default:
		require.FailNow(t, "两个请求都失败", "%v / %v", errs[0], errs[1])
	}
	assert.Zero(t, x.count(t, `SELECT count(*) FROM iam_user u WHERE u.tenant_id = ? AND u.deleted_at IS NULL
AND u.department_id IS NOT NULL
AND NOT EXISTS (SELECT 1 FROM department d WHERE d.tenant_id = u.tenant_id AND d.id = u.department_id)`, x.tenant),
		"挂在已删除部门上的用户")
}

// t2Pause 在只读快照事务中第一次读取完成后暂停（不论先读版本还是先读结果），等测试放行后继续，
// 用于把并发写事务的提交精确地插入两次读取之间。
type t2Pause struct {
	once    sync.Once
	reached chan struct{}
	resume  chan struct{}
	open    func()
}

func newT2Pause(t *testing.T) *t2Pause {
	t.Helper()
	p := &t2Pause{reached: make(chan struct{}), resume: make(chan struct{})}
	p.open = sync.OnceFunc(func() { close(p.resume) })
	t.Cleanup(p.open)
	return p
}

func (p *t2Pause) after(ctx context.Context) {
	p.once.Do(func() {
		close(p.reached)
		select {
		case <-p.resume:
		case <-ctx.Done():
		}
	})
}

// t2PausingVersions 包装 data.VersionRepo：读取租户设置或角色权限后触发暂停。
type t2PausingVersions struct {
	*data.VersionRepo
	p *t2Pause
}

func (v t2PausingVersions) GetTenantSetting(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	s, err := v.VersionRepo.GetTenantSetting(ctx, tenantID)
	v.p.after(ctx)
	return s, err
}

func (v t2PausingVersions) RolePermissionsByCode(ctx context.Context, tenantID uuid.UUID, code string,
) ([]string, error) {
	perms, err := v.VersionRepo.RolePermissionsByCode(ctx, tenantID, code)
	v.p.after(ctx)
	return perms, err
}

// t2PausingDepartments 包装部门仓储：展开子树后触发暂停。
type t2PausingDepartments struct {
	biz.DepartmentRepo
	p *t2Pause
}

func (d t2PausingDepartments) ExpandSubtrees(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, limit int,
) ([]uuid.UUID, error) {
	out, err := d.DepartmentRepo.ExpandSubtrees(ctx, tenantID, ids, limit)
	d.p.after(ctx)
	return out, err
}

// t2Paused 在后台执行 read，等它在第一次读取后暂停，再执行 write（并发写事务，须在暂停期间提交），
// 然后放行 read 并返回其结果。
func t2Paused[T any](t *testing.T, p *t2Pause, read func() (T, error), write func()) T {
	t.Helper()
	type result struct {
		v   T
		err error
	}
	done := make(chan result, 1)
	go func() {
		v, err := read()
		done <- result{v, err}
	}()
	select {
	case <-p.reached:
	case r := <-done:
		require.FailNow(t, "读取未在快照中暂停", "%v", r.err)
	}
	write()
	p.open()
	r := <-done
	require.NoError(t, r.err)
	return r.v
}

// t2MoveVsExpand：ExpandDepartments 在只读快照中读到第一项后，MoveDepartment 把子部门移出并提交（递增
// org_tree_version）；展开结果与版本仍来自同一快照（旧结果 + 旧版本），之后的展开得到新结果 + 新版本，
// 不会出现「旧结果 + 新版本」使缓存方把旧结果记在新版本下。
func t2MoveVsExpand(t *testing.T, x *t2Env) {
	root := x.dept(t, "总部", "", "")
	a := x.dept(t, "A", root.GetName(), "")
	a1 := x.dept(t, "A1", a.GetName(), "")
	b := x.dept(t, "B", root.GetName(), "")
	aID, a1ID := t2ID(t, a.GetName()), t2ID(t, a1.GetName())

	internal := iamv1.NewInternalServiceClient(x.e.conn)
	device := withToken(x.e.device.token(t, &principal.Principal{Type: principal.TypeService, ID: "device"}))
	expand := func() *iamv1.ExpandDepartmentsResponse {
		resp, err := internal.ExpandDepartments(device, &iamv1.ExpandDepartmentsRequest{
			TenantId: x.tenant.String(), DepartmentIds: []string{aID.String()},
		})
		require.NoError(t, err)
		return resp
	}
	before := expand()
	require.ElementsMatch(t, []string{aID.String(), a1ID.String()}, before.GetDepartmentIds())

	// 与生产相同的用例与仓储，只在仓储外包一层暂停。
	d := data.New(x.e.db.App, clock.Real(), idgen.V7{})
	p := newT2Pause(t)
	uc := biz.NewDepartmentUsecase(biz.DepartmentDeps{
		Tx:          data.NewTransactor(d),
		Departments: t2PausingDepartments{DepartmentRepo: data.NewDepartmentRepo(d), p: p},
		VersionRepo: t2PausingVersions{VersionRepo: data.NewVersionRepo(d), p: p},
	})
	type expanded struct {
		ids     []uuid.UUID
		version int64
	}
	got := t2Paused(t, p, func() (expanded, error) {
		ids, v, err := uc.ExpandDepartments(context.Background(), x.tenant, []uuid.UUID{aID})
		return expanded{ids, v}, err
	}, func() {
		_, err := x.depts.MoveDepartment(x.padm, &iamv1.MoveDepartmentRequest{Name: a1.GetName(), Parent: b.GetName()})
		require.NoError(t, err)
	})
	assert.ElementsMatch(t, []uuid.UUID{aID, a1ID}, got.ids, "快照中的展开结果")
	assert.Equal(t, before.GetOrgTreeVersion(), got.version, "与展开结果同一快照的版本")

	after := expand()
	assert.Equal(t, []string{aID.String()}, after.GetDepartmentIds())
	assert.Equal(t, before.GetOrgTreeVersion()+1, after.GetOrgTreeVersion())
}

// t2UpdateRoleVsResolve：ResolveRolePermissions 在只读快照中读到第一项后，UpdateRole 修改权限或数据范围并提交
// （递增 perm_version）；解析结果与版本仍来自同一快照（旧权限 + 旧版本），之后的解析得到新权限 + 新版本。
func t2UpdateRoleVsResolve(t *testing.T, x *t2Env) {
	r := x.role(t, "t2_viewer", "device:thing:read")
	internal := iamv1.NewInternalServiceClient(x.e.conn)
	device := withToken(x.e.device.token(t, &principal.Principal{Type: principal.TypeService, ID: "device"}))
	resolve := func() *iamv1.ResolveRolePermissionsResponse {
		resp, err := internal.ResolveRolePermissions(device, &iamv1.ResolveRolePermissionsRequest{
			TenantId: x.tenant.String(), Role: r.GetCode(),
		})
		require.NoError(t, err)
		return resp
	}
	d := data.New(x.e.db.App, clock.Real(), idgen.V7{})
	// 权限变化可区分快照：非快照读取会得到「新权限 + 旧版本」；数据范围变化只递增版本，确认快照内版本仍为旧值。
	perms := []string{"device:thing:read", "device:thing:update"}
	updates := []struct {
		name string
		role *iamv1.Role
		mask string
	}{
		{"权限", &iamv1.Role{Name: r.GetName(), Permissions: perms}, "permissions"},
		{"数据范围", &iamv1.Role{Name: r.GetName(), DataScope: iamv1.DataScope_DATA_SCOPE_SELF}, "data_scope"},
	}
	for _, u := range updates {
		t.Run(u.name, func(t *testing.T) {
			before := resolve()
			p := newT2Pause(t)
			versions := t2PausingVersions{VersionRepo: data.NewVersionRepo(d), p: p}
			resolver := biz.NewRoleResolver(data.NewTransactor(d), versions, versions)
			type resolved struct {
				perms   []string
				version int64
			}
			got := t2Paused(t, p, func() (resolved, error) {
				perms, v, err := resolver.Resolve(context.Background(), x.tenant, r.GetCode())
				return resolved{perms, v}, err
			}, func() {
				_, err := x.roles.UpdateRole(x.padm, &iamv1.UpdateRoleRequest{
					Role: u.role, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{u.mask}},
				})
				require.NoError(t, err)
			})
			assert.ElementsMatch(t, before.GetPermissions(), got.perms, "快照中的权限")
			assert.Equal(t, before.GetPermVersion(), got.version, "与权限同一快照的版本")
			after := resolve()
			assert.Equal(t, before.GetPermVersion()+1, after.GetPermVersion())
			if u.mask == "permissions" {
				assert.ElementsMatch(t, u.role.GetPermissions(), after.GetPermissions())
			} else {
				assert.ElementsMatch(t, before.GetPermissions(), after.GetPermissions())
			}
		})
	}
}

// t2LeaderAudits 返回 outbox 中针对 dept 的 audit.iam.department.updated 记录。
func (x *t2Env) t2LeaderAudits(t *testing.T, dept string) []*eventv1.AuditRecord {
	t.Helper()
	var out []*eventv1.AuditRecord
	for _, row := range deptOutbox(t, x.e, x.tenant) {
		if row.Subject != "audit.iam.department.updated" {
			continue
		}
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(row.Payload, rec))
		if rec.GetResourceName() == dept {
			out = append(out, rec)
		}
	}
	return out
}

// t2DeleteLeader：删除担任部门负责人的用户时，同一事务清空部门负责人，并为该部门写一条 updated 审计
// （changed_fields 为 leader，前值为原负责人）。
func t2DeleteLeader(t *testing.T, x *t2Env) {
	leader := x.user(t, "t2-dave", "")
	dept := x.dept(t, "研发", "", leader)
	other := x.dept(t, "测试", "", "")
	require.Equal(t, leader, dept.GetLeader())

	_, err := x.users.DeleteUser(x.padm, &iamv1.DeleteUserRequest{Name: leader})
	require.NoError(t, err)
	got, err := x.depts.GetDepartment(x.padm, &iamv1.GetDepartmentRequest{Name: dept.GetName()})
	require.NoError(t, err)
	assert.Empty(t, got.GetLeader())
	assert.NotEqual(t, dept.GetEtag(), got.GetEtag(), "清空负责人使部门 etag 变化")

	recs := x.t2LeaderAudits(t, dept.GetName())
	require.Len(t, recs, 1)
	assert.Contains(t, recs[0].GetChangedFields(), "leader")
	assert.Equal(t, leader, recs[0].GetOldValue().AsMap()["leader"])
	assert.NotContains(t, recs[0].GetNewValue().AsMap(), "leader")
	assert.Empty(t, x.t2LeaderAudits(t, other.GetName()), "未受影响的部门不记审计")
}

// t2DeleteUserVsSetLeader：删除用户与把该用户设为部门负责人同时进行。两者都取租户级锁：删除先提交时设负责人在锁内
// 读不到用户（USER_NOT_FOUND），设负责人先提交时删除把它清空并审计；任何情况下都没有以已删除用户为负责人的部门。
func t2DeleteUserVsSetLeader(t *testing.T, x *t2Env) {
	u := x.user(t, "t2-erin", "")
	dept := x.dept(t, "运维", "", "")
	errs := x.race(t, "SELECT id FROM iam_user WHERE tenant_id = ? AND id = ? FOR UPDATE",
		[]any{x.tenant, t2ID(t, u)},
		func() error {
			_, err := x.users.DeleteUser(x.padm, &iamv1.DeleteUserRequest{Name: u})
			return err
		},
		func() error {
			_, err := x.depts.UpdateDepartment(x.padm, &iamv1.UpdateDepartmentRequest{
				Department: &iamv1.Department{Name: dept.GetName(), Leader: u},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"leader"}},
			})
			return err
		})
	require.NoError(t, errs[0], "删除用户总能成功")
	got, err := x.depts.GetDepartment(x.padm, &iamv1.GetDepartmentRequest{Name: dept.GetName()})
	require.NoError(t, err)
	assert.Empty(t, got.GetLeader())
	if errs[1] == nil {
		// 设负责人先提交：一条设负责人的审计 + 一条删除用户时清空负责人的审计。
		assert.Len(t, x.t2LeaderAudits(t, dept.GetName()), 2)
	} else {
		assert.Equal(t, "USER_NOT_FOUND", userITReason(errs[1]), "%v", errs[1])
		assert.Empty(t, x.t2LeaderAudits(t, dept.GetName()))
	}
	assert.Zero(t, x.count(t, `SELECT count(*) FROM department d WHERE d.tenant_id = ? AND d.leader_user_id IS NOT NULL
AND NOT EXISTS (SELECT 1 FROM iam_user u WHERE u.tenant_id = d.tenant_id AND u.id = d.leader_user_id
AND u.deleted_at IS NULL)`, x.tenant), "以已删除用户为负责人的部门")
}

// caller 返回持有角色 roles、数据范围为 ds（部门为 orgs）的本租户用户主体。
func (x *t2Env) caller(t *testing.T, ds principal.DataScope, orgs []string, roles ...string) context.Context {
	t.Helper()
	p := &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: x.tenant.String(), Roles: roles, DataScope: ds,
	}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, t2ID(t, o).String())
	}
	return withToken(x.e.apigw.token(t, p))
}

// t2UpdateRoleVsMoveUser：A（D1 及下级）把角色 R 的数据范围从 SELF 放宽为本部门及下级，B（自定义 {D1, D2}）同时把
// 绑定 R 的用户 U 从 D1 调到 D2。两者各自只按对方修改前的状态判定（A 看被授予者的旧部门 D1、B 看 U 的旧角色 SELF），
// 不串行时都会提交，U 得到 D2 子树上的本部门及下级——任一串行顺序都会拒绝其中一方。调部门与 UpdateRole 在租户级锁下
// 串行：A 先提交时 B 按新数据范围判定（宽于自定义），B 先提交时 A 看到被授予者在不可见的 D2，后执行的一方都返回
// PERMISSION_NOT_GRANTABLE。
func t2UpdateRoleVsMoveUser(t *testing.T, x *t2Env) {
	root := x.dept(t, "总部", "", "")
	d1 := x.dept(t, "D1", root.GetName(), "")
	d2 := x.dept(t, "D2", root.GetName(), "")
	r, err := x.roles.CreateRole(x.padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "t2_target", DisplayName: "t2_target", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"device:thing:read"},
	}})
	require.NoError(t, err)
	u := x.user(t, "t2-frank", d1.GetName(), r.GetName())
	x.role(t, "t2_role_admin", "iam:role:*", "device:thing:read")
	x.role(t, "t2_user_admin", "iam:user:*", "device:thing:read")
	a := x.caller(t, principal.ScopeOrgAndBelow, []string{d1.GetName()}, "t2_role_admin")
	b := x.caller(t, principal.ScopeCustom, []string{d1.GetName(), d2.GetName()}, "t2_user_admin")

	errs := x.race(t, "SELECT tenant_id FROM tenant_setting WHERE tenant_id = ? FOR UPDATE", []any{x.tenant},
		func() error {
			_, err := x.roles.UpdateRole(a, &iamv1.UpdateRoleRequest{
				Role:       &iamv1.Role{Name: r.GetName(), DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"data_scope"}},
			})
			return err
		},
		func() error {
			_, err := x.users.UpdateUser(b, &iamv1.UpdateUserRequest{
				User:       &iamv1.User{Name: u, Department: d2.GetName()},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"department"}},
			})
			return err
		})
	gotRole, err := x.roles.GetRole(x.padm, &iamv1.GetRoleRequest{Name: r.GetName()})
	require.NoError(t, err)
	gotUser, err := x.users.GetUser(x.padm, &iamv1.GetUserRequest{Name: u})
	require.NoError(t, err)
	switch {
	case errs[0] == nil:
		assert.Equal(t, "PERMISSION_NOT_GRANTABLE", userITReason(errs[1]), "%v", errs[1])
		assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, gotRole.GetDataScope())
		assert.Equal(t, d1.GetName(), gotUser.GetDepartment())
	case errs[1] == nil:
		assert.Equal(t, "PERMISSION_NOT_GRANTABLE", userITReason(errs[0]), "%v", errs[0])
		assert.Equal(t, iamv1.DataScope_DATA_SCOPE_SELF, gotRole.GetDataScope())
		assert.Equal(t, d2.GetName(), gotUser.GetDepartment())
	default:
		require.FailNow(t, "两个请求都失败", "%v / %v", errs[0], errs[1])
	}
}

// t2BatchCreateOverlap：两个 BatchCreateUsers 含相同的两个登录名且顺序相反，同时写入。仓储按登录名排序写入，
// 两个事务在唯一索引上按同一顺序等待对方，不会互相等待而死锁（由用例外层断言没有 40P01 重试）；恰好一方成功，
// 另一方返回 USERNAME_DUPLICATED。多轮执行以覆盖不同的交错。
func t2BatchCreateOverlap(t *testing.T, x *t2Env) {
	dept := x.dept(t, "批量", "", "")
	batch := func(names ...string) func() error {
		return func() error {
			reqs := make([]*iamv1.CreateUserRequest, 0, len(names))
			for _, n := range names {
				reqs = append(reqs, &iamv1.CreateUserRequest{User: &iamv1.User{Username: n, Department: dept.GetName()}})
			}
			_, err := x.users.BatchCreateUsers(x.padm, &iamv1.BatchCreateUsersRequest{Requests: reqs})
			return err
		}
	}
	for i := range 10 {
		a, b := "t2-a"+strconv.Itoa(i), "t2-b"+strconv.Itoa(i)
		// 两个请求都在对部门 FOR KEY SHARE 时等待持锁事务，放行后同时进入写入。
		errs := x.race(t, "SELECT id FROM department WHERE tenant_id = ? AND id = ? FOR UPDATE",
			[]any{x.tenant, t2ID(t, dept.GetName())}, batch(a, b), batch(b, a))
		ok := 0
		for _, err := range errs {
			if err == nil {
				ok++
				continue
			}
			assert.Equal(t, "USERNAME_DUPLICATED", userITReason(err), "%v", err)
		}
		require.Equal(t, 1, ok, "第 %d 轮恰好一个批量创建成功", i)
		assert.Equal(t, int64(2), x.count(t, `SELECT count(*) FROM iam_user WHERE tenant_id = ? AND username IN (?, ?)
AND deleted_at IS NULL`, x.tenant, a, b))
	}
}
