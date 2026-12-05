//go:build integration

package apigw

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

const (
	// initialPassword 是管理员设置的初始口令，firstPassword 是首次登录改后的口令（都满足默认口令策略）。
	initialPassword = "Str0ng-Secret!x"
	firstPassword   = "Fresh-Batt3ry-Staple!"
	// effectWait 是吊销、停用与启用经事件到达 apigw 后生效的期限（设计第 2 节：5 秒内）。
	effectWait = 5 * time.Second
	// accessKeyWait 是 AK 失效的期限：app.changed 广播使缓存失效，缓存有效期 60s 兜底（iam 设计 G4）。
	accessKeyWait = 60 * time.Second
	// pollInterval 是 eventually 的轮询间隔。
	pollInterval = 100 * time.Millisecond
)

// session 是一个经 apigw 登录的用户会话。
type session struct {
	access, refresh string
}

func (s session) auth() map[string]string { return bearer(s.access) }

// login 经 apigw 调用 Login。
func (s *stack) login(t *testing.T, tenant, username, password string) reply {
	t.Helper()
	return s.call(t, http.MethodPost, "/api/v1/auth:login", &iamv1.LoginRequest{
		Tenant: tenant, Username: username, Password: password,
	}, nil)
}

// firstLogin 完成管理员创建的账号的首次登录：Login 返回 PASSWORD_EXPIRED，经 ChangeExpiredPassword 改密后取得令牌。
func (s *stack) firstLogin(t *testing.T, tenant, username string) session {
	t.Helper()
	r := s.login(t, tenant, username, initialPassword)
	require.Equal(t, http.StatusBadRequest, r.status, r.raw)
	require.Equal(t, "PASSWORD_EXPIRED", r.body.Reason, "管理员创建的账号首次登录必须改密")
	r = s.call(t, http.MethodPost, "/api/v1/auth:changeExpiredPassword", &iamv1.ChangeExpiredPasswordRequest{
		Tenant: tenant, Username: username, Password: initialPassword, NewPassword: firstPassword,
	}, nil)
	var resp iamv1.ChangeExpiredPasswordResponse
	r.decode(t, &resp)
	return session{access: resp.GetTokens().GetAccessToken(), refresh: resp.GetTokens().GetRefreshToken()}
}

// relogin 以首次登录改后的口令再次登录（新会话）。
func (s *stack) relogin(t *testing.T, tenant, username string) session {
	t.Helper()
	var resp iamv1.LoginResponse
	s.login(t, tenant, username, firstPassword).decode(t, &resp)
	return session{access: resp.GetTokens().GetAccessToken(), refresh: resp.GetTokens().GetRefreshToken()}
}

// account 以 h 的身份读取当前账号。
func (s *stack) account(t *testing.T, h map[string]string) reply {
	t.Helper()
	return s.call(t, http.MethodGet, "/api/v1/account", nil, h)
}

// eventually 在 wait 内轮询 GET path，直到状态码为 want 且 reason 一致（reason 为空时不比较）。
func (s *stack) eventually(t *testing.T, wait time.Duration, path string, h map[string]string, want int,
	reason string,
) reply {
	t.Helper()
	var (
		last    reply
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		last, lastErr = s.tryCall(t.Context(), http.MethodGet, path, nil, h)
		return lastErr == nil && last.status == want && (reason == "" || last.body.Reason == reason)
	}, wait, pollInterval, "期望 %s 在 %s 内返回 %d %s", path, wait, want, reason) {
		t.Fatalf("最后一次：err=%v status=%d body=%s", lastErr, last.status, last.raw)
	}
	return last
}

// TestGatewayScenario 走通设计第 16 节的服务级场景：padm 建租户 → 租户管理员首次登录 → 部门、角色、用户 → 强制下线后
// 旧令牌 5 秒内 SESSION_REVOKED → 分配角色后 TOKEN_REFRESH_REQUIRED、刷新后可用 → 停用租户后 5 秒内 TENANT_DISABLED、
// 代租户写被拒、启用后恢复 → AK/SK 签名调用与禁用应用后失效。
func TestGatewayScenario(t *testing.T) {
	s := startStack(t)

	// padm 建租户（standard 套餐开通 open_api）；新租户的事件尚未到达时，代租户与登录经回源放行
	var tn iamv1.Tenant
	s.call(t, http.MethodPost, "/api/v1/tenants", &iamv1.Tenant{
		Code: "acme", DisplayName: "Acme 物联", Plan: "plans/standard",
		InitialAdmin: &iamv1.Tenant_InitialAdmin{
			Username: "admin", DisplayName: "管理员", Password: initialPassword, Email: "admin@acme.example.com",
		},
	}, s.padm(t)).decode(t, &tn)
	tenantID := resourceID(tn.GetName())

	// 租户管理员首次登录（含改密），经 apigw 访问自己的账号
	admin := s.firstLogin(t, "acme", "admin")
	var acct iamv1.Account
	s.account(t, admin.auth()).decode(t, &acct)
	assert.Equal(t, "admin", acct.GetUser().GetUsername())
	assert.Equal(t, tn.GetName(), acct.GetTenant())
	assert.Equal(t, []string{"tenant_admin"}, acct.GetRoleCodes())

	// 管理操作：部门、只读角色、用户 bob（暂无角色）
	var dept iamv1.Department
	s.call(t, http.MethodPost, "/api/v1/departments", &iamv1.Department{DisplayName: "研发部"}, admin.auth()).
		decode(t, &dept)
	var role iamv1.Role
	s.call(t, http.MethodPost, "/api/v1/roles", &iamv1.Role{
		Code: "reader", DisplayName: "只读", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"iam:user:read"},
	}, admin.auth()).decode(t, &role)
	var bob iamv1.User
	s.call(t, http.MethodPost, "/api/v1/users", &iamv1.User{
		Username: "bob", DisplayName: "Bob", Department: dept.GetName(), Password: initialPassword,
	}, admin.auth()).decode(t, &bob)

	t.Run("强制下线后旧令牌在期限内被拒", func(t *testing.T) {
		old := s.firstLogin(t, "acme", "bob")
		require.Equal(t, http.StatusOK, s.account(t, old.auth()).status)
		s.call(t, http.MethodPost, "/api/v1/"+bob.GetName()+":forceLogout", &iamv1.ForceLogoutUserRequest{},
			admin.auth()).decode(t, &iamv1.ForceLogoutUserResponse{})
		s.eventually(t, effectWait, "/api/v1/account", old.auth(), http.StatusUnauthorized, "SESSION_REVOKED")
		r := s.call(t, http.MethodPost, "/api/v1/auth:refreshToken", &iamv1.RefreshTokenRequest{
			RefreshToken: old.refresh,
		}, nil)
		assert.Equal(t, http.StatusUnauthorized, r.status, "会话已吊销，refresh token 同样失效：%s", r.raw)
	})

	t.Run("分配角色后须刷新令牌", func(t *testing.T) {
		cur := s.relogin(t, "acme", "bob")
		r := s.call(t, http.MethodGet, "/api/v1/users", nil, cur.auth())
		require.Equal(t, http.StatusForbidden, r.status, "没有角色时无权读取用户：%s", r.raw)
		s.call(t, http.MethodPost, "/api/v1/"+bob.GetName()+":assignRoles", &iamv1.AssignUserRolesRequest{
			Roles: []string{role.GetName()},
		}, admin.auth()).decode(t, &iamv1.User{})
		s.eventually(t, effectWait, "/api/v1/users", cur.auth(), http.StatusUnauthorized, "TOKEN_REFRESH_REQUIRED")

		var refreshed iamv1.RefreshTokenResponse
		s.call(t, http.MethodPost, "/api/v1/auth:refreshToken", &iamv1.RefreshTokenRequest{
			RefreshToken: cur.refresh,
		}, nil).decode(t, &refreshed)
		next := bearer(refreshed.GetTokens().GetAccessToken())
		var users iamv1.ListUsersResponse
		s.call(t, http.MethodGet, "/api/v1/users", nil, next).decode(t, &users)
		assert.NotEmpty(t, users.GetUsers(), "刷新后的令牌带新角色")
	})

	t.Run("停用租户后拒绝与启用后恢复", func(t *testing.T) {
		require.Equal(t, http.StatusOK, s.account(t, admin.auth()).status)
		tenantPath := "/api/v1/" + tn.GetName()
		s.call(t, http.MethodPost, tenantPath+":disable", &iamv1.DisableTenantRequest{}, s.padm(t)).
			decode(t, &iamv1.Tenant{})
		s.eventually(t, effectWait, "/api/v1/account", admin.auth(), http.StatusBadRequest, "TENANT_DISABLED")

		// 目标租户已停用：代租户只读放行，写被拒
		delegated := withTenant(s.padm(t), tenantID)
		assert.Equal(t, http.StatusOK, s.call(t, http.MethodGet, "/api/v1/users", nil, delegated).status)
		r := s.call(t, http.MethodPost, "/api/v1/departments", &iamv1.Department{DisplayName: "停用期间"}, delegated)
		assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
		assert.Equal(t, "TENANT_DISABLED", r.body.Reason)

		s.call(t, http.MethodPost, tenantPath+":enable", &iamv1.EnableTenantRequest{}, s.padm(t)).
			decode(t, &iamv1.Tenant{})
		s.eventually(t, effectWait, "/api/v1/account", admin.auth(), http.StatusOK, "")
		r = s.call(t, http.MethodPost, "/api/v1/departments", &iamv1.Department{DisplayName: "启用之后"},
			withTenant(s.padm(t), tenantID))
		assert.Equal(t, http.StatusOK, r.status, "启用后代租户写恢复：%s", r.raw)
	})

	t.Run("AK/SK 签名调用与禁用应用后失效", func(t *testing.T) {
		var a iamv1.App
		s.call(t, http.MethodPost, "/api/v1/apps", &iamv1.App{
			DisplayName: "数据看板", Roles: []string{role.GetName()},
		}, admin.auth()).decode(t, &a)
		var key iamv1.AccessKey
		s.call(t, http.MethodPost, "/api/v1/"+a.GetName()+"/accessKeys", &iamv1.AccessKey{}, admin.auth()).
			decode(t, &key)
		require.NotEmpty(t, key.GetSecretAccessKey(), "SK 只在创建响应中返回一次")

		r := s.signed(t, key.GetAccessKeyId(), key.GetSecretAccessKey(), "/api/v1/users")
		require.Equal(t, http.StatusOK, r.status, r.raw)
		r = s.signed(t, key.GetAccessKeyId(), "wrong-"+key.GetSecretAccessKey(), "/api/v1/users")
		assert.Equal(t, http.StatusUnauthorized, r.status, r.raw)
		assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason)

		s.call(t, http.MethodPost, "/api/v1/"+a.GetName()+":disable", &iamv1.DisableAppRequest{}, admin.auth()).
			decode(t, &iamv1.App{})
		var lastErr error
		if !assert.Eventually(t, func() bool {
			r, lastErr = s.trySigned(t.Context(), key.GetAccessKeyId(), key.GetSecretAccessKey(), "/api/v1/users")
			return lastErr == nil && r.status == http.StatusUnauthorized
		}, accessKeyWait, pollInterval, "禁用应用后 AK 失效") {
			t.Fatalf("最后一次：err=%v status=%d body=%s", lastErr, r.status, r.raw)
		}
		assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason, r.raw)
	})
}
