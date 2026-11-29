//go:build integration

package server

import (
	"context"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/mq"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// refresh 用 refresh token 刷新。
func (f *authITFixture) refresh(ctx context.Context, raw string) (*iamv1.AuthTokens, error) {
	resp, err := f.auth.RefreshToken(ctx, &iamv1.RefreshTokenRequest{RefreshToken: raw})
	return resp.GetTokens(), err
}

// authRefreshITSelf 返回登录结果对应的用户主体令牌（apigw 签发，声明取自访问令牌）；mutate 可调整主体。
func authRefreshITSelf(t *testing.T, e *testEnv, tokens *iamv1.AuthTokens, mutate func(p *principal.Principal),
) context.Context {
	t.Helper()
	c := authITDecode(t, e, tokens.GetAccessToken())
	p := &principal.Principal{
		Type: principal.TypeUser, ID: c.Subject, TenantID: c.TenantID, SessionID: c.SessionID, Roles: c.Roles,
		DataScope: c.DataScope, OrgIDs: c.OrgIDs, PermVersion: c.PermVersion, PlatformAdmin: c.PlatformAdmin,
	}
	if mutate != nil {
		mutate(p)
	}
	return withToken(e.apigw.token(t, p))
}

// authRefreshITTamper 把 refresh token（rt1.<kid>.<tenant32>.<session32>.<gen>.<mac>）的第 idx 段替换为 v。
func authRefreshITTamper(raw string, idx int, v string) string {
	parts := strings.Split(raw, ".")
	parts[idx] = v
	return strings.Join(parts, ".")
}

// authRefreshITRevoked 返回租户 outbox 中用户 uid 的 token.revoked 事件。
func authRefreshITRevoked(t *testing.T, x *tenantITEnv, tenant, uid uuid.UUID) []*iamv1.TokenRevokedPayload {
	t.Helper()
	var out []*iamv1.TokenRevokedPayload
	for _, ev := range x.domainEvents(t, tenant, "dom.iam.token.revoked") {
		p := &iamv1.TokenRevokedPayload{}
		require.NoError(t, ev.GetPayload().UnmarshalTo(p))
		if p.GetUserId() == uid.String() {
			out = append(out, p)
		}
	}
	return out
}

// TestAuthRefreshSource 覆盖第 9.1 节的 RefreshToken 与 Logout：RefreshToken 无令牌可调用（匿名）；Logout 无令牌或受众为
// iot-internal 的用户令牌 UNAUTHENTICATED，APP / SERVICE 主体 PERMISSION_DENIED。
func TestAuthRefreshSource(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", nil)

	_, err := f.refresh(context.Background(), "rt1.r1.x")
	assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "匿名可调用")

	ks, err := authn.NewKeySet(&e.apigw.key)
	require.NoError(t, err)
	foreign, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	user := &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: f.tenant.String(), SessionID: uuid.NewString(),
	}
	wrongAud, _, err := foreign.Issue(user)
	require.NoError(t, err)
	cases := []struct {
		name string
		ctx  context.Context
		code errorx.Code
	}{
		{"无令牌", context.Background(), errorx.CodeUnauthenticated},
		{"APP 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeApp, ID: uuid.NewString(), TenantID: f.tenant.String(),
		})), errorx.CodePermissionDenied},
		{"SERVICE 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "apigw",
		})), errorx.CodePermissionDenied},
		{"受众为 iot-internal 的用户令牌", withToken(wrongAud), errorx.CodeUnauthenticated},
	}
	for _, c := range cases {
		_, err := f.auth.Logout(c.ctx, &iamv1.LogoutRequest{})
		assert.Equal(t, c.code, userITCode(err), c.name)
	}
}

// TestAuthRefreshIntegration 覆盖第 9.4 节：轮换、宽限期内并发刷新、超出宽限重放、篡改、禁用用户与重置口令、Logout
// （含代租户主体）。
func TestAuthRefreshIntegration(t *testing.T) {
	e := authITServer(t, nil)
	x := newTenantITEnv(t, e)
	f := newAuthITFixture(t, e, "", nil)

	t.Run("轮换", func(t *testing.T) {
		uid := f.user(t, "rot", nil)
		ctx := authITCtx(t, e, authITNewIP())
		t1, err := f.login(ctx, "rot", authITPassword)
		require.NoError(t, err)
		sid := authITSessionID(t, t1)
		t2, err := f.refresh(ctx, t1.GetRefreshToken())
		require.NoError(t, err)
		assert.NotEqual(t, t1.GetRefreshToken(), t2.GetRefreshToken())
		assert.True(t, strings.HasPrefix(t2.GetRefreshToken(), "rt1.r1."))
		assert.Equal(t, t1.GetSession(), t2.GetSession())
		assert.Equal(t, sid.String(), authITDecode(t, e, t2.GetAccessToken()).SessionID)
		assert.Equal(t, authITDecode(t, e, t1.GetAccessToken()).SessionID,
			authITDecode(t, e, t2.GetAccessToken()).SessionID)
		s := f.session(t, sid)
		assert.Equal(t, biz.SessionActive, s.State)
		assert.Equal(t, int64(2), s.RefreshGeneration)
		assert.Equal(t, int64(1), s.Revision, "轮换不递增 revision")
		assert.Equal(t, "user:"+uid.String(), s.UpdatedBy)
		assert.WithinDuration(t, s.RefreshedAt.Add(2*time.Hour), s.IdleExpireAt, time.Second)
		assert.Empty(t, authITLogs(t, e, f.tenant, "session_id = ? AND event <> 'login'", sid), "刷新不写登录日志")
	})

	t.Run("宽限期内并发刷新", func(t *testing.T) {
		uid := f.user(t, "grace", nil)
		ctx := authITCtx(t, e, authITNewIP())
		t1, err := f.login(ctx, "grace", authITPassword)
		require.NoError(t, err)
		var (
			wg   sync.WaitGroup
			got  [2]*iamv1.AuthTokens
			errs [2]error
		)
		for i := range got {
			wg.Go(func() { got[i], errs[i] = f.refresh(ctx, t1.GetRefreshToken()) })
		}
		wg.Wait()
		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		assert.Equal(t, got[0].GetRefreshToken(), got[1].GetRefreshToken(), "宽限期内得到相同的 refresh token")
		s := f.session(t, authITSessionID(t, t1))
		assert.Equal(t, biz.SessionActive, s.State)
		assert.Equal(t, int64(2), s.RefreshGeneration)
		assert.Empty(t, authRefreshITRevoked(t, x, f.tenant, uid), "不吊销")
	})

	t.Run("超出宽限重放", func(t *testing.T) {
		uid := f.user(t, "replay", nil)
		ip := authITNewIP()
		ctx := authITCtx(t, e, ip)
		t1, err := f.login(ctx, "replay", authITPassword)
		require.NoError(t, err)
		sid := authITSessionID(t, t1)
		t2, err := f.refresh(ctx, t1.GetRefreshToken())
		require.NoError(t, err)
		f.exec(t, "UPDATE session SET refreshed_at = refreshed_at - interval '10 seconds' WHERE id = ?", sid)

		_, err = f.refresh(ctx, t1.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_REUSED", authITErr(err).Reason())
		s := f.session(t, sid)
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "refresh_token_reused", s.RevokeReason)
		assert.Equal(t, "system:iam", s.UpdatedBy, "提交者未经认证")
		events := authRefreshITRevoked(t, x, f.tenant, uid)
		require.Len(t, events, 1)
		assert.Equal(t, []string{sid.String()}, events[0].GetSessionIds())
		assert.Equal(t, iamv1.TokenRevokedPayload_REASON_REFRESH_TOKEN_REUSED, events[0].GetReason())
		logs := authITLogs(t, e, f.tenant, "session_id = ? AND event = 'refresh_token_reused'", sid)
		require.Len(t, logs, 1)
		assert.Equal(t, authITLogRow{
			Username: "replay", Event: "refresh_token_reused", Result: "failed", FailureReason: "refresh_token_reused",
			UserID: &uid, SessionID: &sid, ClientIP: &ip, UserAgent: authITUserAgent, CreatedBy: "system:iam",
		}, logs[0])

		_, err = f.refresh(ctx, t2.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "会话已吊销，最新令牌同样失效")
	})

	t.Run("篡改", func(t *testing.T) {
		f.user(t, "tamper", nil)
		ctx := authITCtx(t, e, authITNewIP())
		t1, err := f.login(ctx, "tamper", authITPassword)
		require.NoError(t, err)
		other, err := f.login(ctx, "tamper", authITPassword)
		require.NoError(t, err)
		raw, sid := t1.GetRefreshToken(), authITSessionID(t, t1)
		mac := strings.Split(raw, ".")[5]
		flipped := "A" + mac[1:]
		if mac[0] == 'A' {
			flipped = "B" + mac[1:]
		}
		cases := map[string]string{
			"MAC":    authRefreshITTamper(raw, 5, flipped),
			"租户段":    authRefreshITTamper(raw, 2, idgen.Compact(x.normal)),
			"会话段":    authRefreshITTamper(raw, 3, idgen.Compact(authITSessionID(t, other))),
			"代数":     authRefreshITTamper(raw, 4, "2"),
			"不存在的租户": authRefreshITTamper(raw, 2, idgen.Compact(uuid.New())),
		}
		for name, tampered := range cases {
			_, err := f.refresh(ctx, tampered)
			assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), name)
		}
		for _, id := range []uuid.UUID{sid, authITSessionID(t, other)} {
			s := f.session(t, id)
			assert.Equal(t, biz.SessionActive, s.State, "会话不被吊销")
			assert.Equal(t, int64(1), s.RefreshGeneration)
		}
	})

	t.Run("禁用用户与重置口令", func(t *testing.T) {
		users := iamv1.NewUserServiceClient(e.conn)
		padm := withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeUser, ID: uuid.NewString(), TenantID: f.tenant.String(), PlatformAdmin: true,
			HomeTenantID: biz.PlatformTenantID.String(),
		}))
		ctx := authITCtx(t, e, authITNewIP())
		disabledID := f.user(t, "disabled", nil)
		disabled, err := f.login(ctx, "disabled", authITPassword)
		require.NoError(t, err)
		resetID := f.user(t, "reset", nil)
		reset, err := f.login(ctx, "reset", authITPassword)
		require.NoError(t, err)

		_, err = users.DisableUser(padm, &iamv1.DisableUserRequest{Name: "users/" + disabledID.String()})
		require.NoError(t, err)
		_, err = users.ResetUserPassword(padm, &iamv1.ResetUserPasswordRequest{
			Name: "users/" + resetID.String(), NewPassword: "An0ther-Secret!y",
		})
		require.NoError(t, err)

		_, err = f.refresh(ctx, disabled.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "禁用用户")
		assert.Equal(t, "user_disabled", f.session(t, authITSessionID(t, disabled)).RevokeReason)
		_, err = f.refresh(ctx, reset.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "重置口令")
		assert.Equal(t, "password_changed", f.session(t, authITSessionID(t, reset)).RevokeReason)
	})

	t.Run("Logout", func(t *testing.T) {
		uid := f.user(t, "bye", nil)
		ctx := authITCtx(t, e, authITNewIP())
		tokens, err := f.login(ctx, "bye", authITPassword)
		require.NoError(t, err)
		sid := authITSessionID(t, tokens)
		self := authRefreshITSelf(t, e, tokens, nil)
		auditsBefore := authITOutboxCount(t, e, f.tenant, "audit.")

		_, err = f.auth.Logout(self, &iamv1.LogoutRequest{})
		require.NoError(t, err)
		s := f.session(t, sid)
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "logout", s.RevokeReason)
		assert.Equal(t, "user:"+uid.String(), s.UpdatedBy)
		events := authRefreshITRevoked(t, x, f.tenant, uid)
		require.Len(t, events, 1)
		assert.Equal(t, []string{sid.String()}, events[0].GetSessionIds())
		assert.Equal(t, iamv1.TokenRevokedPayload_REASON_LOGOUT, events[0].GetReason())
		assert.Equal(t, auditsBefore+1, authITOutboxCount(t, e, f.tenant, "audit."), "恰好一条审计")
		assert.Equal(t, 1, authITOutboxCount(t, e, f.tenant, "audit.iam.session.revoked"))
		logs := authITLogs(t, e, f.tenant, "session_id = ? AND event = 'logout'", sid)
		require.Len(t, logs, 1)
		assert.Equal(t, authITLogRow{
			Username: "bye", Event: "logout", Result: "succeeded", UserID: &uid, SessionID: &sid,
			CreatedBy: "user:" + uid.String(),
		}, logs[0])

		outbox := len(deptOutbox(t, e, f.tenant))
		_, err = f.auth.Logout(self, &iamv1.LogoutRequest{})
		require.NoError(t, err, "重复注销幂等")
		assert.Len(t, deptOutbox(t, e, f.tenant), outbox, "重复注销不写事件与审计")
		assert.Len(t, authITLogs(t, e, f.tenant, "session_id = ? AND event = 'logout'", sid), 1)
		_, err = f.refresh(ctx, tokens.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason())
	})

	t.Run("代租户主体注销平台租户中的会话", func(t *testing.T) {
		pf := authITFixtureOf(t, e, biz.PlatformTenantID, biz.PlatformTenantCode)
		pf.setPolicy(t, nil)
		uid := pf.user(t, "padm-bye", nil)
		ctx := authITCtx(t, e, authITNewIP())
		tokens, err := pf.loginCaptcha(ctx, t, "padm-bye", authITPassword)
		require.NoError(t, err)
		sid := authITSessionID(t, tokens)
		self := authRefreshITSelf(t, e, tokens, func(p *principal.Principal) {
			p.TenantID, p.HomeTenantID, p.PlatformAdmin = f.tenant.String(), biz.PlatformTenantID.String(), true
		})
		_, err = pf.auth.Logout(self, &iamv1.LogoutRequest{})
		require.NoError(t, err)
		s := pf.session(t, sid)
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "logout", s.RevokeReason)
		assert.Len(t, authITLogs(t, e, biz.PlatformTenantID, "session_id = ? AND event = 'logout'", sid), 1)
		assert.Len(t, authRefreshITRevoked(t, x, biz.PlatformTenantID, uid), 1)
	})
}

// TestAuthRefreshTenantDisabled 覆盖停用租户（0031 移交）：停用后刷新 TENANT_DISABLED；启用后停用前的会话
// REFRESH_TOKEN_INVALID（sessions_not_before）；启用后新登录的会话可刷新（以改库模拟 5 秒余量之后）。
func TestAuthRefreshTenantDisabled(t *testing.T) {
	e := authITServer(t, nil)
	x := newTenantITEnv(t, e)
	f := newAuthITFixture(t, e, "", nil)
	padm := x.user(t, func(p *principal.Principal) {
		p.TenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
	})
	name := "tenants/" + f.tenant.String()
	f.user(t, "dis", nil)
	ctx := authITCtx(t, e, authITNewIP())
	before, err := f.login(ctx, "dis", authITPassword)
	require.NoError(t, err)

	_, err = x.tenants.DisableTenant(padm, &iamv1.DisableTenantRequest{Name: name})
	require.NoError(t, err)
	_, err = f.refresh(ctx, before.GetRefreshToken())
	assert.Equal(t, "TENANT_DISABLED", authITErr(err).Reason())

	_, err = x.tenants.EnableTenant(padm, &iamv1.EnableTenantRequest{Name: name})
	require.NoError(t, err)
	_, err = f.refresh(ctx, before.GetRefreshToken())
	assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "会话建立于停用之前")
	assert.Equal(t, biz.SessionActive, f.session(t, authITSessionID(t, before)).State, "只拒绝刷新，不改会话")

	after, err := f.login(ctx, "dis", authITPassword)
	require.NoError(t, err)
	// 模拟新会话在停用 1 分钟后（超过 5 秒余量）建立：停用时刻与停用前的会话一起前移 1 分钟。
	f.exec(t, "UPDATE tenant SET sessions_not_before = sessions_not_before - interval '1 minute' WHERE id = ?", f.tenant)
	f.exec(t, "UPDATE session SET created_at = created_at - interval '1 minute' WHERE id = ?",
		authITSessionID(t, before))
	_, err = f.refresh(ctx, after.GetRefreshToken())
	require.NoError(t, err, "启用后新登录的会话可刷新")
	_, err = f.refresh(ctx, before.GetRefreshToken())
	assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason())
}

// TestAuthRefreshPolicy 覆盖刷新时生效的租户策略：登录 IP 白名单（含不可信来源；白名单外提交上一代且超出宽限的令牌
// 按重放吊销）与收紧的绝对超时。
func TestAuthRefreshPolicy(t *testing.T) {
	e := authITServer(t, nil)

	t.Run("登录 IP 白名单", func(t *testing.T) {
		f := newAuthITFixture(t, e, "", nil)
		f.user(t, "ipu", nil)
		ctx := authITCtx(t, e, authITNewIP())
		t1, err := f.login(ctx, "ipu", authITPassword)
		require.NoError(t, err)
		sid := authITSessionID(t, t1)
		f.setPolicy(t, func(p *biz.SecurityPolicy) {
			p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
		})

		_, err = f.refresh(ctx, t1.GetRefreshToken())
		assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason())
		assert.Equal(t, biz.SessionActive, f.session(t, sid).State, "会话仍有效")
		forged := metadata.AppendToOutgoingContext(context.Background(), grpcx.HeaderClientIP, "192.0.2.10")
		_, err = f.refresh(forged, t1.GetRefreshToken())
		assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason(), "无令牌伪造客户端 IP")
		device := metadata.AppendToOutgoingContext(withToken(e.device.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "device",
		})), grpcx.HeaderClientIP, "192.0.2.10")
		_, err = f.refresh(device, t1.GetRefreshToken())
		assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason(), "device 令牌伪造客户端 IP")
		ks, err := authn.NewKeySet(&e.apigw.key)
		require.NoError(t, err)
		foreign, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
		require.NoError(t, err)
		replayed, _, err := foreign.Issue(&principal.Principal{Type: principal.TypeService, ID: "apigw"})
		require.NoError(t, err)
		_, err = f.refresh(metadata.AppendToOutgoingContext(withToken(replayed), grpcx.HeaderClientIP, "192.0.2.10"),
			t1.GetRefreshToken())
		assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason(), "受众为 iot-internal 的 apigw 令牌被忽略")

		inside := authITCtx(t, e, "192.0.2.10")
		_, err = f.refresh(inside, t1.GetRefreshToken())
		require.NoError(t, err, "白名单内可信来源")
		f.exec(t, "UPDATE session SET refreshed_at = refreshed_at - interval '10 seconds' WHERE id = ?", sid)
		_, err = f.refresh(ctx, t1.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_REUSED", authITErr(err).Reason(), "重放判定先于白名单")
		s := f.session(t, sid)
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "refresh_token_reused", s.RevokeReason)
	})

	t.Run("策略收紧", func(t *testing.T) {
		f := newAuthITFixture(t, e, "", nil)
		f.user(t, "abs", nil)
		ctx := authITCtx(t, e, authITNewIP())
		tokens, err := f.login(ctx, "abs", authITPassword)
		require.NoError(t, err)
		sid := authITSessionID(t, tokens)
		// 模拟会话已建立 2 小时。
		f.exec(t, "UPDATE session SET created_at = created_at - interval '2 hours' WHERE id = ?", sid)
		rotated, err := f.refresh(ctx, tokens.GetRefreshToken())
		require.NoError(t, err, "默认策略（7 天）的绝对超时未到")
		s := f.session(t, sid)
		assert.WithinDuration(t, s.CreatedAt.Add(7*24*time.Hour), s.AbsoluteExpireAt, time.Second,
			"绝对超时取登录时与当前策略中较早者")

		f.setPolicy(t, func(p *biz.SecurityPolicy) { p.Session.AbsoluteTimeout = time.Hour })
		_, err = f.refresh(ctx, rotated.GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "收紧后已超过绝对超时")
		assert.Equal(t, int64(2), f.session(t, sid).RefreshGeneration, "拒绝时不轮换")
	})
}

// TestAuthRevokePropagation 覆盖 G3「同一用户连续吊销两个会话」：两个会话依次注销（Logout）或由管理员强制下线
// （SessionService.RevokeSession），DOMAIN 流上的 dom.iam.token.revoked 在 5 秒内先后收到两条，sid 分别为两个会话
// （JetStream 临时消费者，过滤该 subject）。
func TestAuthRevokePropagation(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", nil)
	f.users.templateRole(t, "tenant_admin")
	admin := sessionITUser(t, e, f.tenant, func(p *principal.Principal) { p.Roles = []string{"tenant_admin"} })
	sessions := iamv1.NewSessionServiceClient(e.conn)
	paths := []struct {
		name   string
		revoke func(t *testing.T, tokens *iamv1.AuthTokens)
	}{
		{"Logout", func(t *testing.T, tokens *iamv1.AuthTokens) {
			_, err := f.auth.Logout(authRefreshITSelf(t, e, tokens, nil), &iamv1.LogoutRequest{})
			require.NoError(t, err)
		}},
		{"RevokeSession", func(t *testing.T, tokens *iamv1.AuthTokens) {
			_, err := sessions.RevokeSession(admin, &iamv1.RevokeSessionRequest{Name: tokens.GetSession()})
			require.NoError(t, err)
		}},
	}
	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			authRevokePropagation(t, e, f, path.revoke)
		})
	}
}

// authRevokePropagation 为新用户登录两次，用 revoke 依次吊销两个会话，断言 token.revoked 的送达与顺序。
func authRevokePropagation(t *testing.T, e *testEnv, f *authITFixture,
	revoke func(t *testing.T, tokens *iamv1.AuthTokens),
) {
	t.Helper()
	username := "prop-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
	uid := f.user(t, username, nil)
	ctx := context.Background()
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	// 有序消费者在第一次 Fetch 时才在服务端创建，DeliverNew 会漏掉此前已发布的事件；从吊销之前的流序号开始投递。
	stream, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	cons, err := js.OrderedConsumer(ctx, mq.StreamDomain, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{"dom.iam.token.revoked"}, DeliverPolicy: jetstream.DeliverByStartSequencePolicy,
		OptStartSeq: info.State.LastSeq + 1,
	})
	require.NoError(t, err)

	sids := make([]string, 0, 2)
	for range 2 {
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), username, authITPassword)
		require.NoError(t, err)
		sids = append(sids, authITSessionID(t, tokens).String())
		revoke(t, tokens)
	}

	var got []string
	require.Eventually(t, func() bool {
		batch, err := cons.Fetch(10, jetstream.FetchMaxWait(200*time.Millisecond))
		if err != nil {
			return false
		}
		for msg := range batch.Messages() {
			ev := &eventv1.DomainEvent{}
			if proto.Unmarshal(msg.Data(), ev) != nil {
				continue
			}
			p := &iamv1.TokenRevokedPayload{}
			if ev.GetPayload().UnmarshalTo(p) == nil && p.GetUserId() == uid.String() {
				got = append(got, p.GetSessionIds()...)
			}
		}
		return len(got) >= len(sids)
	}, 5*time.Second, 50*time.Millisecond, "token.revoked 未在 5 秒内送达")
	assert.Equal(t, sids, got)
}
