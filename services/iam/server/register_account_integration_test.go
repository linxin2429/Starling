//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/catalog"
)

// accountITCall 以 ctx 调用 AccountService 的五个方法（写方法使用不会改变状态的参数），返回各方法的错误。
func accountITCall(ctx context.Context, c iamv1.AccountServiceClient) map[string]error {
	out := map[string]error{}
	_, out["GetAccount"] = c.GetAccount(ctx, &iamv1.GetAccountRequest{Name: "account"})
	_, out["UpdateAccount"] = c.UpdateAccount(ctx, &iamv1.UpdateAccountRequest{
		Account:    &iamv1.Account{Name: "account", User: &iamv1.User{DisplayName: "x"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"user.display_name"}},
	})
	_, out["ChangeAccountPassword"] = c.ChangeAccountPassword(ctx, &iamv1.ChangeAccountPasswordRequest{
		Name: "account", Password: "Wrong-Passw0rd!x", NewPassword: "N3w-Secret-Kiwi!",
	})
	_, out["ListAccountSessions"] = c.ListAccountSessions(ctx, &iamv1.ListAccountSessionsRequest{})
	_, out["RevokeAccountSession"] = c.RevokeAccountSession(ctx, &iamv1.RevokeAccountSessionRequest{
		Name: "account", Session: "users/" + uuid.NewString() + "/sessions/" + uuid.NewString(),
	})
	return out
}

// accountITMenus 断言菜单只含有权限的页面 / 按钮及至少有一个可见子节点的目录，且非顶层节点的上级都在结果中（没有孤立
// 节点），返回菜单编码。
func accountITMenus(t *testing.T, acc *iamv1.Account) []string {
	t.Helper()
	set, err := authz.NewSet(acc.GetPermissions()...)
	require.NoError(t, err)
	parents := map[string]bool{}
	names := map[string]bool{}
	for _, m := range acc.GetMenus() {
		parents[m.GetParent()] = true
		names[m.GetName()] = true
	}
	codes := make([]string, 0, len(acc.GetMenus()))
	for _, m := range acc.GetMenus() {
		if m.GetParent() != "" {
			assert.True(t, names[m.GetParent()], "菜单 %s 的上级 %s 不在结果中", m.GetName(), m.GetParent())
		}
		if m.GetKind() == iamv1.Menu_KIND_DIRECTORY {
			assert.True(t, parents[m.GetName()], "目录 %s 没有可见子节点", m.GetName())
		} else {
			assert.True(t, set.AllowsCode(m.GetPermission()), "菜单 %s 的权限 %s 未授予", m.GetName(), m.GetPermission())
		}
		codes = append(codes, m.GetName())
	}
	return codes
}

// TestAccountServiceAuthz 覆盖第 9.5 节的主体矩阵：普通用户（无角色）5 个方法全部可用且权限与菜单为空；tenant_viewer 只见
// 有权限的页面及其目录；padm 可见平台专用节点；padm 代租户操作的是平台租户中的本人；APP / SERVICE 为 PERMISSION_DENIED；
// 无令牌与受众不符为 UNAUTHENTICATED。
func TestAccountServiceAuthz(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", nil)
	client := iamv1.NewAccountServiceClient(e.conn)
	cat, err := catalog.Load()
	require.NoError(t, err)

	t.Run("普通用户（无角色）", func(t *testing.T) {
		f.user(t, "plain", nil)
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), "plain", authITPassword)
		require.NoError(t, err)
		self := authRefreshITSelf(t, e, tokens, nil)
		acc, err := client.GetAccount(self, &iamv1.GetAccountRequest{Name: "account"})
		require.NoError(t, err)
		assert.Empty(t, acc.GetPermissions())
		assert.Empty(t, acc.GetMenus())
		assert.Empty(t, acc.GetRoleCodes())
		for name, err := range accountITCall(self, client) {
			switch name {
			case "ChangeAccountPassword":
				assert.Equal(t, "PASSWORD_MISMATCH", authITErr(err).Reason(), name)
			case "RevokeAccountSession":
				assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason(), name)
			default:
				assert.NoError(t, err, name)
			}
		}
	})

	t.Run("tenant_viewer", func(t *testing.T) {
		uid := f.user(t, "viewer", nil)
		f.bind(t, uid, f.users.templateRole(t, "tenant_viewer"))
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), "viewer", authITPassword)
		require.NoError(t, err)
		acc, err := client.GetAccount(authRefreshITSelf(t, e, tokens, nil), &iamv1.GetAccountRequest{Name: "account"})
		require.NoError(t, err)
		assert.Equal(t, []string{"tenant_viewer"}, acc.GetRoleCodes())
		codes := accountITMenus(t, acc)
		require.NotEmpty(t, codes)
		set, err := authz.NewSet(acc.GetPermissions()...)
		require.NoError(t, err)
		hidden := 0
		for _, m := range cat.Menus() {
			if m.Permission != "" && !m.PlatformOnly && !set.AllowsCode(m.Permission) {
				hidden++
				assert.NotContains(t, codes, "menus/"+m.Code)
			}
		}
		assert.Positive(t, hidden, "目录中存在 tenant_viewer 无权查看的节点")
	})

	newTenantITEnv(t, e) // 创建平台租户
	pf := authITFixtureOf(t, e, biz.PlatformTenantID, biz.PlatformTenantCode)
	pf.setPolicy(t, nil)
	padmID := pf.user(t, "padm-account", nil)
	pf.bind(t, padmID, pf.users.templateRole(t, biz.TemplatePlatformSuperAdmin))
	padmTokens, err := pf.loginCaptcha(authITCtx(t, e, authITNewIP()), t, "padm-account", authITPassword)
	require.NoError(t, err)

	t.Run("padm", func(t *testing.T) {
		acc, err := client.GetAccount(authRefreshITSelf(t, e, padmTokens, nil), &iamv1.GetAccountRequest{Name: "account"})
		require.NoError(t, err)
		assert.Equal(t, "tenants/"+biz.PlatformTenantID.String(), acc.GetTenant())
		platformOnly := 0
		for _, m := range acc.GetMenus() {
			if m.GetPlatformOnly() {
				platformOnly++
			}
		}
		assert.Positive(t, platformOnly, "含平台专用节点")
	})

	t.Run("padm 代租户", func(t *testing.T) {
		self := authRefreshITSelf(t, e, padmTokens, func(p *principal.Principal) {
			p.TenantID, p.HomeTenantID, p.PlatformAdmin = f.tenant.String(), biz.PlatformTenantID.String(), true
		})
		acc, err := client.GetAccount(self, &iamv1.GetAccountRequest{Name: "account"})
		require.NoError(t, err)
		assert.Equal(t, "tenants/"+biz.PlatformTenantID.String(), acc.GetTenant(), "操作的是平台租户中的本人")
		assert.Equal(t, "users/"+padmID.String(), acc.GetUser().GetName())
		sessions, err := client.ListAccountSessions(self, &iamv1.ListAccountSessionsRequest{})
		require.NoError(t, err)
		assert.Equal(t, padmTokens.GetSession(), sessions.GetCurrentSession())
	})

	ks, err := authn.NewKeySet(&e.apigw.key)
	require.NoError(t, err)
	foreign, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	wrongAud, _, err := foreign.Issue(&principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: f.tenant.String(), SessionID: uuid.NewString(),
	})
	require.NoError(t, err)
	denied := []struct {
		name string
		ctx  context.Context
		code errorx.Code
	}{
		{"APP 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeApp, ID: uuid.NewString(), TenantID: f.tenant.String(),
		})), errorx.CodePermissionDenied},
		{"SERVICE 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "apigw",
		})), errorx.CodePermissionDenied},
		{"无令牌", context.Background(), errorx.CodeUnauthenticated},
		{"受众为 iot-internal 的用户令牌", withToken(wrongAud), errorx.CodeUnauthenticated},
	}
	for _, c := range denied {
		for name, err := range accountITCall(c.ctx, client) {
			assert.Equal(t, c.code, userITCode(err), c.name+" "+name)
		}
	}
}

// TestAccountServiceIntegration 覆盖第 9.5 节的功能：完整邮箱、单字段 PATCH 与审计、错误 etag、原口令错误计数与锁定、
// 改密吊销其他会话且当前会话仍可刷新、会话列表标出当前会话、吊销别人与自己的会话。
func TestAccountServiceIntegration(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) { p.Lockout.MaxFailures = 3 })
	client := iamv1.NewAccountServiceClient(e.conn)

	t.Run("资料", func(t *testing.T) {
		uid := f.user(t, "profile", nil)
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), "profile", authITPassword)
		require.NoError(t, err)
		self := authRefreshITSelf(t, e, tokens, nil)

		before := authITOutboxCount(t, e, f.tenant, "audit.")
		acc, err := client.UpdateAccount(self, &iamv1.UpdateAccountRequest{
			Account:    &iamv1.Account{User: &iamv1.User{DisplayName: "Profile Owner"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"user.display_name"}},
		})
		require.NoError(t, err)
		assert.Equal(t, "Profile Owner", acc.GetUser().GetDisplayName())
		assert.Equal(t, `"2"`, acc.GetEtag())
		assert.Equal(t, before+1, authITOutboxCount(t, e, f.tenant, "audit."), "恰好一条审计")
		assert.Equal(t, 1, authITOutboxCount(t, e, f.tenant, "audit.iam.user.updated"))

		acc, err = client.UpdateAccount(self, &iamv1.UpdateAccountRequest{
			Account:    &iamv1.Account{User: &iamv1.User{Email: "Profile@Example.com"}, Etag: acc.GetEtag()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"user.email"}},
		})
		require.NoError(t, err)
		got, err := client.GetAccount(self, &iamv1.GetAccountRequest{Name: "account"})
		require.NoError(t, err)
		assert.Equal(t, "profile@example.com", got.GetUser().GetEmail(), "本人看到完整邮箱")
		assert.Equal(t, acc.GetEtag(), got.GetEtag())
		assert.Equal(t, int64(3), f.getUser(t, uid).Revision)

		_, err = client.UpdateAccount(self, &iamv1.UpdateAccountRequest{
			Account:    &iamv1.Account{User: &iamv1.User{DisplayName: "Stale"}, Etag: `"1"`},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"user.display_name"}},
		})
		assert.Equal(t, errorx.ReasonConflict, authITErr(err).Reason(), "错误 etag")
		audits := authITOutboxCount(t, e, f.tenant, "audit.")
		_, err = client.UpdateAccount(self, &iamv1.UpdateAccountRequest{
			Account:    &iamv1.Account{User: &iamv1.User{DisplayName: "Profile Owner"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"user.display_name"}},
		})
		require.NoError(t, err, "无变化幂等")
		assert.Equal(t, audits, authITOutboxCount(t, e, f.tenant, "audit."), "无变化不审计")
	})

	t.Run("原口令错误计数与锁定", func(t *testing.T) {
		uid := f.user(t, "guess", nil)
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), "guess", authITPassword)
		require.NoError(t, err)
		self := authRefreshITSelf(t, e, tokens, nil)
		change := &iamv1.ChangeAccountPasswordRequest{
			Name: "account", Password: authITWrongPassword, NewPassword: "N3w-Secret-Kiwi!",
		}
		_, err = client.ChangeAccountPassword(self, change)
		assert.Equal(t, "PASSWORD_MISMATCH", authITErr(err).Reason())
		assert.Equal(t, 1, f.getUser(t, uid).FailedLoginCount, "库内失败计数 +1")
		assert.Empty(t, authITLogs(t, e, f.tenant, "user_id = ? AND result = 'failed'", uid), "不写登录日志")
		for range 2 {
			_, err = client.ChangeAccountPassword(self, change)
			assert.Equal(t, "PASSWORD_MISMATCH", authITErr(err).Reason())
		}
		u := f.getUser(t, uid)
		require.NotNil(t, u.LockedUntil, "达到上限后库内锁定")
		change.Password = authITPassword
		_, err = client.ChangeAccountPassword(self, change)
		assert.Equal(t, "ACCOUNT_LOCKED", authITErr(err).Reason(), "锁定期内即使原口令正确")
		assert.NotEmpty(t, authITErr(err).Metadata()["retry_after_seconds"])
	})

	t.Run("改密吊销其他会话", func(t *testing.T) {
		uid := f.user(t, "rotate", nil)
		ctx := authITCtx(t, e, authITNewIP())
		current, err := f.login(ctx, "rotate", authITPassword)
		require.NoError(t, err)
		other, err := f.login(ctx, "rotate", authITPassword)
		require.NoError(t, err)
		self := authRefreshITSelf(t, e, current, nil)
		audits := authITOutboxCount(t, e, f.tenant, "audit.")

		resp, err := client.ChangeAccountPassword(self, &iamv1.ChangeAccountPasswordRequest{
			Name: "account", Password: authITPassword, NewPassword: "N3w-Secret-Kiwi!",
		})
		require.NoError(t, err)
		assert.Equal(t, int32(1), resp.GetRevokedSessionCount())
		s := f.session(t, authITSessionID(t, other))
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "password_changed", s.RevokeReason)
		assert.Equal(t, "user:"+uid.String(), s.UpdatedBy)
		assert.Equal(t, biz.SessionActive, f.session(t, authITSessionID(t, current)).State)
		assert.Equal(t, audits+1, authITOutboxCount(t, e, f.tenant, "audit."), "恰好一条审计")
		assert.Equal(t, 1, authITOutboxCount(t, e, f.tenant, "audit.iam.user.password_changed"))
		_, err = f.refresh(ctx, current.GetRefreshToken())
		require.NoError(t, err, "当前会话仍可刷新")
		_, err = f.refresh(ctx, other.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason())
		_, err = f.login(ctx, "rotate", "N3w-Secret-Kiwi!")
		require.NoError(t, err, "新口令可登录")
		assert.False(t, f.getUser(t, uid).PasswordChangeRequired)
	})

	t.Run("会话列表与吊销", func(t *testing.T) {
		uid := f.user(t, "sessions", nil)
		f.user(t, "stranger", nil)
		ctx := authITCtx(t, e, authITNewIP())
		current, err := f.login(ctx, "sessions", authITPassword)
		require.NoError(t, err)
		second, err := f.login(ctx, "sessions", authITPassword)
		require.NoError(t, err)
		stranger, err := f.login(ctx, "stranger", authITPassword)
		require.NoError(t, err)
		self := authRefreshITSelf(t, e, current, nil)

		list, err := client.ListAccountSessions(self, &iamv1.ListAccountSessionsRequest{})
		require.NoError(t, err)
		assert.Equal(t, current.GetSession(), list.GetCurrentSession())
		names := make([]string, 0, len(list.GetSessions()))
		for _, s := range list.GetSessions() {
			names = append(names, s.GetName())
		}
		assert.Equal(t, []string{second.GetSession(), current.GetSession()}, names, "按创建时间倒序")

		_, err = client.RevokeAccountSession(self, &iamv1.RevokeAccountSessionRequest{
			Name: "account", Session: stranger.GetSession(),
		})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason(), "别人的会话")
		assert.Equal(t, biz.SessionActive, f.session(t, authITSessionID(t, stranger)).State)
		forged := "users/" + uid.String() + "/sessions/" + authITSessionID(t, stranger).String()
		_, err = client.RevokeAccountSession(self, &iamv1.RevokeAccountSessionRequest{Name: "account", Session: forged})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason(), "把别人的会话挂在本人名下")
		assert.Equal(t, biz.SessionActive, f.session(t, authITSessionID(t, stranger)).State)

		audits := authITOutboxCount(t, e, f.tenant, "audit.")
		_, err = client.RevokeAccountSession(self, &iamv1.RevokeAccountSessionRequest{
			Name: "account", Session: second.GetSession(),
		})
		require.NoError(t, err)
		s := f.session(t, authITSessionID(t, second))
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "logout", s.RevokeReason)
		assert.Equal(t, audits+1, authITOutboxCount(t, e, f.tenant, "audit."), "恰好一条审计")
		assert.Len(t, authITLogs(t, e, f.tenant, "session_id = ? AND event = 'logout'", authITSessionID(t, second)), 1)
		_, err = client.RevokeAccountSession(self, &iamv1.RevokeAccountSessionRequest{
			Name: "account", Session: second.GetSession(),
		})
		require.NoError(t, err, "已结束幂等")
		assert.Equal(t, audits+1, authITOutboxCount(t, e, f.tenant, "audit."), "幂等不审计")

		list, err = client.ListAccountSessions(self, &iamv1.ListAccountSessionsRequest{})
		require.NoError(t, err)
		require.Len(t, list.GetSessions(), 1)
		assert.Equal(t, current.GetSession(), list.GetSessions()[0].GetName())

		_, err = client.RevokeAccountSession(self, &iamv1.RevokeAccountSessionRequest{
			Name: "account", Session: current.GetSession(),
		})
		require.NoError(t, err, "吊销当前会话")
		list, err = client.ListAccountSessions(self, &iamv1.ListAccountSessionsRequest{})
		require.NoError(t, err)
		assert.Empty(t, list.GetSessions())
		assert.Empty(t, list.GetCurrentSession(), "当前会话不在列表中时为空")
	})

	t.Run("当前会话已结束的写操作", func(t *testing.T) {
		f.user(t, "ended", nil)
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), "ended", authITPassword)
		require.NoError(t, err)
		self := authRefreshITSelf(t, e, tokens, nil)
		_, err = f.auth.Logout(self, &iamv1.LogoutRequest{})
		require.NoError(t, err)
		_, err = client.UpdateAccount(self, &iamv1.UpdateAccountRequest{
			Account:    &iamv1.Account{User: &iamv1.User{DisplayName: "late"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"user.display_name"}},
		})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason())
		_, err = client.ChangeAccountPassword(self, &iamv1.ChangeAccountPasswordRequest{
			Name: "account", Password: authITPassword, NewPassword: "N3w-Secret-Kiwi!",
		})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason())
		_, err = client.GetAccount(self, &iamv1.GetAccountRequest{Name: "account"})
		require.NoError(t, err, "只读方法不复核会话")
	})
}
