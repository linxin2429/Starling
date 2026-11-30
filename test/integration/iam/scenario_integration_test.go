//go:build integration

package iam

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	// bootstrapPassword 满足平台口令策略；initialPassword 是管理员设置的初始口令，firstPassword 是首次登录改后的口令。
	bootstrapPassword = "Corr3ct-Horse-Battery"
	initialPassword   = "Str0ng-Secret!x"
	firstPassword     = "Fresh-Batt3ry-Staple!"
	// auditWait 是审计经 outbox、AUDIT 流与 iam-audit 消费者落库的等待上限。
	auditWait = 30 * time.Second
)

// scenario 持有场景中各服务的客户端。
type scenario struct {
	e        *iamEnv
	auth     iamv1.AuthServiceClient
	tenants  iamv1.TenantServiceClient
	depts    iamv1.DepartmentServiceClient
	roles    iamv1.RoleServiceClient
	users    iamv1.UserServiceClient
	apps     iamv1.AppServiceClient
	internal iamv1.InternalServiceClient
	audit    iamv1.AuditServiceClient
}

func newScenario(e *iamEnv) *scenario {
	return &scenario{
		e: e, auth: iamv1.NewAuthServiceClient(e.conn), tenants: iamv1.NewTenantServiceClient(e.conn),
		depts: iamv1.NewDepartmentServiceClient(e.conn), roles: iamv1.NewRoleServiceClient(e.conn),
		users: iamv1.NewUserServiceClient(e.conn), apps: iamv1.NewAppServiceClient(e.conn),
		internal: iamv1.NewInternalServiceClient(e.conn), audit: iamv1.NewAuditServiceClient(e.conn),
	}
}

// domainErr 断言调用失败，返回 gRPC 错误转换后的领域错误。
func domainErr(t *testing.T, err error) *errorx.Error {
	t.Helper()
	require.Error(t, err)
	return grpcx.FromError(err)
}

// resourceID 返回资源名（<collection>/<id>）中的 ID。
func resourceID(t *testing.T, name string) uuid.UUID {
	t.Helper()
	id, err := uuid.Parse(name[strings.LastIndexByte(name, '/')+1:])
	require.NoError(t, err, name)
	return id
}

// firstLogin 完成管理员创建的账号的首次登录：Login 返回 PASSWORD_EXPIRED，经 ChangeExpiredPassword 改密后取得令牌，
// 返回经 JWKS 校验的访问令牌声明。
func (s *scenario) firstLogin(t *testing.T, tenant, username string) *authn.UserClaims {
	t.Helper()
	_, err := s.auth.Login(s.e.gateway(t), &iamv1.LoginRequest{Tenant: tenant, Username: username, Password: initialPassword})
	require.Equal(t, "PASSWORD_EXPIRED", domainErr(t, err).Reason(), "管理员创建的账号首次登录必须改密")
	resp, err := s.auth.ChangeExpiredPassword(s.e.gateway(t), &iamv1.ChangeExpiredPasswordRequest{
		Tenant: tenant, Username: username, Password: initialPassword, NewPassword: firstPassword,
	})
	require.NoError(t, err)
	c := s.e.claims(t, resp.GetTokens().GetAccessToken())
	require.Equal(t, username, s.username(s.e.userCtx(t, c), t, "users/"+c.Subject))

	// 改密后以新口令正常登录。
	again, err := s.auth.Login(s.e.gateway(t), &iamv1.LoginRequest{Tenant: tenant, Username: username, Password: firstPassword})
	require.NoError(t, err)
	assert.Equal(t, c.Subject, s.e.claims(t, again.GetTokens().GetAccessToken()).Subject)
	return c
}

// username 以 ctx 的身份读取用户 name 的登录名。
func (s *scenario) username(ctx context.Context, t *testing.T, name string) string {
	t.Helper()
	u, err := s.users.GetUser(ctx, &iamv1.GetUserRequest{Name: name})
	require.NoError(t, err)
	return u.GetUsername()
}

// dept 以 ctx 的身份在 parent（为空表示根）下创建部门，返回资源名。
func (s *scenario) dept(ctx context.Context, t *testing.T, name, parent string) string {
	t.Helper()
	d, err := s.depts.CreateDepartment(ctx, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{DisplayName: name, Parent: parent},
	})
	require.NoError(t, err)
	return d.GetName()
}

// user 以 ctx 的身份在部门 dept 中创建带初始口令的用户，返回资源名。
func (s *scenario) user(ctx context.Context, t *testing.T, username, dept string) string {
	t.Helper()
	u, err := s.users.CreateUser(ctx, &iamv1.CreateUserRequest{User: &iamv1.User{
		Username: username, DisplayName: username, Department: dept, Password: initialPassword,
	}})
	require.NoError(t, err)
	assert.True(t, u.GetPasswordChangeRequired(), "管理员创建的用户首次登录必须改密")
	return u.GetName()
}

// visibleUsers 以 ctx 的身份列出可见用户的登录名。
func (s *scenario) visibleUsers(ctx context.Context, t *testing.T) []string {
	t.Helper()
	resp, err := s.users.ListUsers(ctx, &iamv1.ListUsersRequest{PageSize: 100})
	require.NoError(t, err)
	out := make([]string, 0, len(resp.GetUsers()))
	for _, u := range resp.GetUsers() {
		out = append(out, u.GetUsername())
	}
	return out
}

// waitAudit 轮询 ListAuditLogs，直到资源 resource 上动作为 action 的审计恰好落库一条，返回该条。
func (s *scenario) waitAudit(ctx context.Context, t *testing.T, resource, action string) *iamv1.AuditLog {
	t.Helper()
	filter := `resource_name = "` + resource + `" action = "` + action + `"`
	var (
		got []*iamv1.AuditLog
		err error
	)
	require.Eventually(t, func() bool {
		var resp *iamv1.ListAuditLogsResponse
		resp, err = s.audit.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{Filter: filter})
		got = resp.GetAuditLogs()
		return err != nil || len(got) > 0
	}, auditWait, 100*time.Millisecond, "审计应经 outbox、AUDIT 流与 iam-audit 消费者落库：%s", filter)
	require.NoError(t, err)
	require.Len(t, got, 1, filter)
	l := got[0]
	assert.Equal(t, iamv1.AuditLog_RESULT_SUCCEEDED, l.GetResult(), filter)
	assert.Equal(t, "iam", l.GetSource(), filter)
	return l
}

// TestIAMScenario 走通设计第 17 节的服务级场景：bootstrap → padm 建租户 → 租户管理员首次登录 → 部门 / 角色（数据范围）/
// 用户与角色分配 → 新用户令牌的数据范围与列表过滤 → 应用与 AK/SK，apigw 解析 → 上述操作的审计可查。
func TestIAMScenario(t *testing.T) {
	e := startIAM(t)
	s := newScenario(e)

	// bootstrap：平台租户与超级管理员。平台租户的验证码恒为 ALWAYS，场景中 padm 令牌由测试以 apigw 身份签发。
	platform := e.bootstrap(t, "root", bootstrapPassword)
	rootID := e.userID(t, platform, "root")
	padm := e.apigw.ctx(t, &principal.Principal{
		Type: principal.TypeUser, ID: rootID.String(), Name: "root", TenantID: platform.String(), PlatformAdmin: true,
		DataScope: principal.ScopeAll,
	})

	// padm 建租户：standard 套餐开通 open_api（应用与 AK/SK）。
	tn, err := s.tenants.CreateTenant(padm, &iamv1.CreateTenantRequest{Tenant: &iamv1.Tenant{
		Code: "acme", DisplayName: "Acme 物联", Plan: "plans/standard",
		InitialAdmin: &iamv1.Tenant_InitialAdmin{
			Username: "admin", DisplayName: "管理员", Password: initialPassword, Email: "admin@acme.example.com",
		},
	}})
	require.NoError(t, err)
	assert.Contains(t, tn.GetFeatures(), "open_api")
	tenant := resourceID(t, tn.GetName())

	// 租户管理员首次登录：tenant_admin，数据范围 ALL。
	adminClaims := s.firstLogin(t, "acme", "admin")
	assert.Equal(t, tenant.String(), adminClaims.TenantID)
	assert.Equal(t, []string{"tenant_admin"}, adminClaims.Roles)
	assert.Equal(t, principal.ScopeAll, adminClaims.DataScope)
	assert.False(t, adminClaims.PlatformAdmin)
	admin := e.userCtx(t, adminClaims)

	// 组织：总部 → 研发部 → 前端组；总部 → 销售部。
	hq := s.dept(admin, t, "总部", "")
	rd := s.dept(admin, t, "研发部", hq)
	fe := s.dept(admin, t, "前端组", rd)
	sales := s.dept(admin, t, "销售部", hq)

	// 角色：本部门及下级的只读。
	role, err := s.roles.CreateRole(admin, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "rd_viewer", DisplayName: "部门只读", DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW,
		Permissions: []string{"iam:user:read", "iam:department:read"},
	}})
	require.NoError(t, err)

	// 用户与角色分配。
	alice := s.user(admin, t, "alice", rd)
	s.user(admin, t, "carol", fe)
	bob := s.user(admin, t, "bob", sales)
	assigned, err := s.users.AssignUserRoles(admin, &iamv1.AssignUserRolesRequest{
		Name: alice, Roles: []string{role.GetName()},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{role.GetName()}, assigned.GetRoles())

	// 新用户登录后的令牌：数据范围为本部门及下级，orgs 为本人部门；列表按数据范围过滤（iam 鉴权不比较 pv，
	// 权限以重新登录后的令牌为准）。
	aliceClaims := s.firstLogin(t, "acme", "alice")
	assert.Equal(t, []string{"rd_viewer"}, aliceClaims.Roles)
	assert.Equal(t, principal.ScopeOrgAndBelow, aliceClaims.DataScope)
	assert.Equal(t, []string{resourceID(t, rd).String()}, aliceClaims.OrgIDs)
	aliceCtx := e.userCtx(t, aliceClaims)
	assert.ElementsMatch(t, []string{"alice", "carol"}, s.visibleUsers(aliceCtx, t), "研发部及下级")
	assert.ElementsMatch(t, []string{"admin", "alice", "bob", "carol"}, s.visibleUsers(admin, t), "ALL")
	_, err = s.users.GetUser(aliceCtx, &iamv1.GetUserRequest{Name: bob})
	assert.Equal(t, errorx.CodeNotFound, domainErr(t, err).Code(), "数据范围外的用户不可见")

	// 应用与 AK/SK：负责人 alice，角色 rd_viewer；apigw 解析 AK 得到 SK 与应用主体。
	app, err := s.apps.CreateApp(admin, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "数据看板", Roles: []string{role.GetName()}, Owner: alice,
	}})
	require.NoError(t, err)
	key, err := s.apps.CreateAccessKey(admin, &iamv1.CreateAccessKeyRequest{Parent: app.GetName(), AccessKey: &iamv1.AccessKey{}})
	require.NoError(t, err)
	require.NotEmpty(t, key.GetSecretAccessKey(), "SK 只在创建响应中返回一次")
	resolved, err := s.internal.ResolveAccessKey(e.gateway(t), &iamv1.ResolveAccessKeyRequest{
		AccessKeyId: key.GetAccessKeyId(),
	})
	require.NoError(t, err)
	assert.Equal(t, key.GetSecretAccessKey(), resolved.GetSecretAccessKey())
	assert.Equal(t, tenant.String(), resolved.GetTenantId())
	assert.Equal(t, resourceID(t, app.GetName()).String(), resolved.GetAppId())
	assert.Equal(t, "数据看板", resolved.GetAppDisplayName())
	assert.Equal(t, []string{"rd_viewer"}, resolved.GetRoleCodes())
	assert.Equal(t, []string{"*"}, resolved.GetScopes(), "未收窄时为 *")
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, resolved.GetDataScope())
	assert.Equal(t, []string{resourceID(t, rd).String()}, resolved.GetDepartmentIds(), "按负责人部门合成")

	// 审计：tenant_admin 没有 iam:auditLog:read，由 padm 代租户查询。
	auditor := e.apigw.ctx(t, &principal.Principal{
		Type: principal.TypeUser, ID: rootID.String(), Name: "root", TenantID: tenant.String(),
		HomeTenantID: platform.String(), PlatformAdmin: true, DataScope: principal.ScopeAll,
	})
	created := s.waitAudit(auditor, t, tn.GetName(), "created")
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, created.GetActorType())
	assert.Equal(t, rootID.String(), created.GetActorId(), "padm 建租户")
	assert.Equal(t, "tenants/"+platform.String(), created.GetActorTenant())
	for _, r := range []string{hq, rd, fe, sales, role.GetName(), alice, bob, app.GetName(), key.GetName()} {
		l := s.waitAudit(auditor, t, r, "created")
		assert.Equal(t, adminClaims.Subject, l.GetActorId(), r)
		assert.Equal(t, "tenants/"+tenant.String(), l.GetActorTenant(), r)
	}
	l := s.waitAudit(auditor, t, alice, "roles_assigned")
	assert.Equal(t, adminClaims.Subject, l.GetActorId())
	got, err := s.audit.GetAuditLog(auditor, &iamv1.GetAuditLogRequest{Name: l.GetName()})
	require.NoError(t, err)
	assert.Equal(t, l.GetName(), got.GetName())
	assert.Equal(t, "tenants/"+tenant.String(), got.GetTenant())
}
