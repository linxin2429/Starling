//go:build integration

package server

import (
	"context"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/cache"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
)

// authRaceITUserLock 锁住用户行（登录会话事务与用户写路径都对它 FOR UPDATE / FOR SHARE）。
const authRaceITUserLock = "SELECT id FROM iam_user WHERE tenant_id = ? AND id = ? FOR UPDATE"

// authRaceITTenantLock 锁住租户行（停用租户 FOR UPDATE，登录与刷新 FOR SHARE）。
const authRaceITTenantLock = "SELECT id FROM tenant WHERE id = ? FOR UPDATE"

// TestAuthConcurrency 覆盖第 9.8 节的认证并发用例：登录、刷新与禁用用户、重置口令、停用租户、UpdateRole 交错时
// 按全局锁顺序（tenant → tenant_setting → iam_user → session）串行，结果与某个串行顺序一致；每个用例结束时断言业务
// 连接池没有发生 40P01 / 40001 重试。
func TestAuthConcurrency(t *testing.T) {
	// 业务连接池须容纳同时等锁的全部请求（默认测试配置为 8）。
	e := authITServer(t, func(c *conf.Config) { c.DB.MaxConns = 16 })
	x := newTenantITEnv(t, e)
	cases := []struct {
		name string
		run  func(t *testing.T, x *tenantITEnv)
	}{
		{"同一用户并发登录不超过会话上限", authRaceITSessionLimit},
		{"登录与禁用用户交错", authRaceITLoginVsDisableUser},
		{"登录与重置口令交错", authRaceITLoginVsResetPassword},
		{"UpdateRole 数据范围与登录交错", authRaceITUpdateRoleVsLogin},
		{"刷新与禁用用户交错", authRaceITRefreshVsDisableUser},
		{"登录挤下线与刷新交错", authRaceITEvictVsRefresh},
		{"刷新与停用租户交错", authRaceITRefreshVsDisableTenant},
		{"登录与停用租户交错", authRaceITLoginVsDisableTenant},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := t2TxMetrics(t, e)
			c.run(t, x)
			after := t2TxMetrics(t, e)
			require.Greater(t, after.txs, before.txs, "事务指标应随本用例的请求增加")
			assert.Zero(t, after.retries-before.retries, "按锁顺序执行时不应发生死锁或序列化失败重试")
		})
	}
}

// authRaceITPlatformAdmin 返回平台超级管理员（平台租户）主体，用于停用与启用租户。
func authRaceITPlatformAdmin(t *testing.T, x *tenantITEnv) context.Context {
	t.Helper()
	return x.user(t, func(p *principal.Principal) {
		p.TenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
	})
}

// authRaceITActive 返回用户 uid 的 active 会话数。
func authRaceITActive(t *testing.T, f *authITFixture, uid uuid.UUID) int64 {
	t.Helper()
	return sessionITCount(t, f.e, f.tenant, "user_id = ? AND state = 'active'", uid)
}

// authRaceITSessionLimit：会话上限 2，同一用户的 6 个登录（不同可信 IP）在用户行锁上同时等待，放行后依次进入会话事务：
// 用户行 FOR UPDATE 使登录互斥，每个登录都看到前一个已提交的会话，全部成功；有效会话恰好 2 个，其余 4 个被
// session_limit 挤下线，各发一条 token.revoked。
func authRaceITSessionLimit(t *testing.T, x *tenantITEnv) {
	const logins, limit = 6, 2
	f := newAuthITFixture(t, x.e, "", func(p *biz.SecurityPolicy) { p.Session.MaxSessionsPerUser = limit })
	uid := f.user(t, "crowd", nil)
	sids := make([]uuid.UUID, logins)
	calls := make([]func() error, logins)
	for i := range calls {
		ctx := authITCtx(t, x.e, authITNewIP())
		calls[i] = func() error {
			tokens, err := f.login(ctx, "crowd", authITPassword)
			if err == nil {
				sids[i] = authITSessionID(t, tokens)
			}
			return err
		}
	}
	errs := tenantRaceIn(t, x, f.tenant, authRaceITUserLock, []any{f.tenant, uid}, true, calls...)
	for i, err := range errs {
		require.NoError(t, err, "第 %d 个登录", i)
	}

	assert.Equal(t, int64(limit), authRaceITActive(t, f, uid), "有效会话恰好等于上限")
	assert.Equal(t, int64(logins-limit), sessionITCount(t, x.e, f.tenant,
		"user_id = ? AND state = 'revoked' AND revoke_reason = 'session_limit'", uid))
	events := authRefreshITRevoked(t, x, f.tenant, uid)
	require.Len(t, events, logins-limit, "每次挤下线一条 token.revoked")
	revoked := make([]uuid.UUID, 0, len(events))
	for _, ev := range events {
		assert.Equal(t, iamv1.TokenRevokedPayload_REASON_SESSION_LIMIT, ev.GetReason())
		require.Len(t, ev.GetSessionIds(), 1)
		revoked = append(revoked, uuid.MustParse(ev.GetSessionIds()[0]))
	}
	for _, sid := range revoked {
		assert.Contains(t, sids, sid, "被挤下线的是本用例建立的会话")
		s := f.session(t, sid)
		assert.Equal(t, biz.SessionRevoked, s.State)
		assert.Equal(t, "session_limit", s.RevokeReason)
	}
}

// authRaceITLoginVsDisableUser：登录（正确口令）与 DisableUser 在用户行锁上交错。禁用先提交时登录在锁内复核看到用户已禁用
// （USER_DISABLED）；登录先提交时禁用吊销其会话（user_disabled）。结束后该用户没有 active 会话。
func authRaceITLoginVsDisableUser(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", nil)
	uid := f.user(t, "dis", nil)
	ctx := authITCtx(t, x.e, authITNewIP())
	padm := roleITPadm(t, x.e, f.tenant)
	users := iamv1.NewUserServiceClient(x.e.conn)
	var tokens *iamv1.AuthTokens
	errs := tenantRaceIn(t, x, f.tenant, authRaceITUserLock, []any{f.tenant, uid}, true,
		func() error {
			var err error
			tokens, err = f.login(ctx, "dis", authITPassword)
			return err
		},
		func() error {
			_, err := users.DisableUser(padm, &iamv1.DisableUserRequest{Name: "users/" + uid.String()})
			return err
		})
	require.NoError(t, errs[1], "禁用总能成功")
	assert.Zero(t, authRaceITActive(t, f, uid), "没有 active 会话")
	if errs[0] != nil {
		assert.Equal(t, "USER_DISABLED", authITErr(errs[0]).Reason(), "%v", errs[0])
		return
	}
	s := f.session(t, authITSessionID(t, tokens))
	assert.Equal(t, biz.SessionRevoked, s.State, "登录先提交：会话被禁用吊销")
	assert.Equal(t, "user_disabled", s.RevokeReason)
}

// authRaceITLoginVsResetPassword：登录（旧口令）与 ResetUserPassword 在用户行锁上交错。重置先提交时登录在锁内复核看到
// 口令哈希已变化（LOGIN_FAILED）；登录先提交时重置吊销其会话（password_changed）。结束后该用户没有 active 会话。
func authRaceITLoginVsResetPassword(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", nil)
	uid := f.user(t, "rst", nil)
	ctx := authITCtx(t, x.e, authITNewIP())
	padm := roleITPadm(t, x.e, f.tenant)
	users := iamv1.NewUserServiceClient(x.e.conn)
	var tokens *iamv1.AuthTokens
	errs := tenantRaceIn(t, x, f.tenant, authRaceITUserLock, []any{f.tenant, uid}, true,
		func() error {
			var err error
			tokens, err = f.login(ctx, "rst", authITPassword)
			return err
		},
		func() error {
			_, err := users.ResetUserPassword(padm, &iamv1.ResetUserPasswordRequest{
				Name: "users/" + uid.String(), NewPassword: "An0ther-Secret!y",
			})
			return err
		})
	require.NoError(t, errs[1], "重置口令总能成功")
	assert.Zero(t, authRaceITActive(t, f, uid), "没有 active 会话")
	if errs[0] != nil {
		assert.Equal(t, "LOGIN_FAILED", authITErr(errs[0]).Reason(), "%v", errs[0])
		return
	}
	s := f.session(t, authITSessionID(t, tokens))
	assert.Equal(t, biz.SessionRevoked, s.State, "登录先提交：会话被重置口令吊销")
	assert.Equal(t, "password_changed", s.RevokeReason)
}

// authRaceITPausingSettings 包装 PermVersionReader：读出 perm_version 后暂停（会话事务内，此时已持有 tenant 与 iam_user
// 行锁，尚未读取角色与数据范围）。
type authRaceITPausingSettings struct {
	biz.PermVersionReader
	p *t2Pause
}

func (s authRaceITPausingSettings) GetTenantSetting(ctx context.Context, tenantID uuid.UUID,
) (*biz.TenantSetting, error) {
	v, err := s.PermVersionReader.GetTenantSetting(ctx, tenantID)
	s.p.after(ctx)
	return v, err
}

// authRaceITWire 按 TestNewWireCtxWithoutGRPC 的写法在服务端同一个库上构造公共装配（另加用户令牌密钥集），
// 供用例取得与生产相同的认证依赖后替换其中的端口。返回装配与认证指标。
func authRaceITWire(t *testing.T, e *testEnv) (*wireCtx, *authMetrics) {
	t.Helper()
	ctx := context.Background()
	a, err := app.New(ctx, e.cfg.App, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, a.Close(context.Background())) })
	m, err := data.NewMetrics(a.Metrics())
	require.NoError(t, err)
	kms, err := crypto.NewKMS(e.cfg.KMS, nil)
	require.NoError(t, err)
	c, err := cache.Open(e.cfg.Cache, cache.WithName("valkey"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })
	keys, err := userKeySet(e.cfg.JWT)
	require.NoError(t, err)
	in := &infra{db: e.db.App, dbDEK: e.db.DEK, cache: c, kms: kms, metrics: m, userKeys: keys}
	w, err := newWireCtx(ctx, a, e.cfg, in)
	require.NoError(t, err)
	am, err := newAuthMetrics(a.Metrics(), in.metrics)
	require.NoError(t, err)
	return w, am
}

// authRaceITUpdateRoleVsLogin（0030 移交）：登录在会话事务中读出 perm_version 后暂停，期间 tenant_admin 经 RPC 把用户唯一的
// 自定义角色的数据范围由 ALL 改为 SELF 并提交（UpdateRole 只取 tenant_setting 与角色行锁，不被暂停的登录阻塞）。登录随后
// 读到新的数据范围：令牌为「旧 pv + SELF」——持有者会因 pv 落后被要求刷新，不会出现「新 pv + 旧数据范围」把旧范围记在
// 新版本下。之后正常登录得到「新 pv + SELF」。另：同一装配上再次构造认证依赖时，限流指标重复注册返回错误。
func authRaceITUpdateRoleVsLogin(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", nil)
	uid := f.user(t, "scope", nil)
	// 权限在 tenant_admin 的可授予范围内（UpdateRole 校验调用方覆盖角色的全部权限）。
	role := f.users.role(t, "scope_ops", "iam:menu:read")
	f.bind(t, uid, role)
	f.users.templateRole(t, "tenant_admin")
	admin := roleITToken(t, x.e, principal.TypeUser, f.tenant, "tenant_admin")
	roles := iamv1.NewRoleServiceClient(x.e.conn)
	pv := roleITPermVersion(t, x.e, f.tenant)

	w, m := authRaceITWire(t, x.e)
	deps, err := authDeps(w, m)
	require.NoError(t, err)
	p := newT2Pause(t)
	deps.Settings = authRaceITPausingSettings{PermVersionReader: deps.Settings, p: p}
	uc := biz.NewAuthUsecase(deps)

	issued := t2Paused(t, p, func() (*biz.IssuedTokens, error) {
		return uc.Login(context.Background(), biz.LoginInput{
			TenantCode: f.code, Username: "scope", Password: authITPassword,
			Client: biz.ClientMeta{IP: netip.MustParseAddr(authITNewIP()), Trusted: true},
		})
	}, func() {
		_, err := roles.UpdateRole(admin, &iamv1.UpdateRoleRequest{
			Role:       &iamv1.Role{Name: "roles/" + role.String(), DataScope: iamv1.DataScope_DATA_SCOPE_SELF},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"data_scope"}},
		})
		require.NoError(t, err, "UpdateRole 不被暂停的登录阻塞")
	})
	claims := authITDecode(t, x.e, issued.AccessToken)
	assert.Equal(t, pv, claims.PermVersion, "暂停前读到的旧 pv")
	assert.Equal(t, principal.ScopeSelf, claims.DataScope, "暂停后读到的新数据范围")
	assert.Equal(t, pv+1, roleITPermVersion(t, x.e, f.tenant))

	tokens, err := f.login(authITCtx(t, x.e, authITNewIP()), "scope", authITPassword)
	require.NoError(t, err)
	fresh := authITDecode(t, x.e, tokens.GetAccessToken())
	assert.Equal(t, pv+1, fresh.PermVersion)
	assert.Equal(t, principal.ScopeSelf, fresh.DataScope)

	_, err = authDeps(w, m)
	require.ErrorContains(t, err, "认证限流指标", "重复注册不被吞掉")
}

// authRaceITRefreshVsDisableUser：持有会话行锁时并发 Refresh 与 DisableUser。刷新取得 iam_user FOR SHARE 后在会话行上等待，
// 禁用在 iam_user FOR UPDATE 上等待刷新（或禁用先取得用户行锁、在吊销会话时等待）；两者按锁顺序串行，无死锁重试。
// 结束后会话为 revoked(user_disabled)；刷新成功（先执行）或 REFRESH_TOKEN_INVALID / USER_DISABLED。
func authRaceITRefreshVsDisableUser(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", nil)
	uid := f.user(t, "rdis", nil)
	ctx := authITCtx(t, x.e, authITNewIP())
	tokens, err := f.login(ctx, "rdis", authITPassword)
	require.NoError(t, err)
	sid := authITSessionID(t, tokens)
	padm := roleITPadm(t, x.e, f.tenant)
	users := iamv1.NewUserServiceClient(x.e.conn)
	errs := tenantRaceIn(t, x, f.tenant, "SELECT id FROM session WHERE tenant_id = ? AND id = ? FOR UPDATE",
		[]any{f.tenant, sid}, true,
		func() error {
			_, err := f.refresh(ctx, tokens.GetRefreshToken())
			return err
		},
		func() error {
			_, err := users.DisableUser(padm, &iamv1.DisableUserRequest{Name: "users/" + uid.String()})
			return err
		})
	require.NoError(t, errs[1], "禁用总能成功")
	if errs[0] != nil {
		assert.Contains(t, []string{"REFRESH_TOKEN_INVALID", "USER_DISABLED"}, authITErr(errs[0]).Reason(), "%v", errs[0])
	}
	s := f.session(t, sid)
	assert.Equal(t, biz.SessionRevoked, s.State)
	assert.Equal(t, "user_disabled", s.RevokeReason)
}

// authRaceITEvictVsRefresh：会话上限 1，持有用户行锁时并发 Refresh(S1) 与新的登录。登录的 iam_user FOR UPDATE 与刷新的
// FOR SHARE 互斥，两者串行、无死锁重试：刷新先执行时轮换 S1、随后登录把它挤下线；登录先执行时 S1 已被挤下线，刷新
// REFRESH_TOKEN_INVALID。S1 最终为 revoked(session_limit)，新会话有效。
func authRaceITEvictVsRefresh(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", func(p *biz.SecurityPolicy) { p.Session.MaxSessionsPerUser = 1 })
	uid := f.user(t, "evict", nil)
	ctx := authITCtx(t, x.e, authITNewIP())
	s1, err := f.login(ctx, "evict", authITPassword)
	require.NoError(t, err)
	other := authITCtx(t, x.e, authITNewIP())
	var s2 *iamv1.AuthTokens
	errs := tenantRaceIn(t, x, f.tenant, authRaceITUserLock, []any{f.tenant, uid}, true,
		func() error {
			_, err := f.refresh(ctx, s1.GetRefreshToken())
			return err
		},
		func() error {
			var err error
			s2, err = f.login(other, "evict", authITPassword)
			return err
		})
	require.NoError(t, errs[1], "登录总能成功")
	if errs[0] != nil {
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(errs[0]).Reason(), "%v", errs[0])
	}
	old := f.session(t, authITSessionID(t, s1))
	assert.Equal(t, biz.SessionRevoked, old.State)
	assert.Equal(t, "session_limit", old.RevokeReason)
	assert.Equal(t, biz.SessionActive, f.session(t, authITSessionID(t, s2)).State)
	assert.Equal(t, int64(1), authRaceITActive(t, f, uid))
}

// authRaceITRefreshVsDisableTenant：持有租户行锁时并发 Refresh 与 DisableTenant。刷新的 tenant FOR SHARE 与停用的
// FOR UPDATE 串行、无死锁：刷新成功（先执行）或 TENANT_DISABLED。启用租户后，用最新的 refresh token 刷新得到
// REFRESH_TOKEN_INVALID（会话建立于 sessions_not_before 之前）。
func authRaceITRefreshVsDisableTenant(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", nil)
	f.user(t, "rten", nil)
	ctx := authITCtx(t, x.e, authITNewIP())
	tokens, err := f.login(ctx, "rten", authITPassword)
	require.NoError(t, err)
	padm := authRaceITPlatformAdmin(t, x)
	name := "tenants/" + f.tenant.String()
	latest := tokens.GetRefreshToken()
	errs := tenantRace(t, x, authRaceITTenantLock, []any{f.tenant}, true,
		func() error {
			refreshed, err := f.refresh(ctx, tokens.GetRefreshToken())
			if err == nil {
				latest = refreshed.GetRefreshToken()
			}
			return err
		},
		func() error {
			_, err := x.tenants.DisableTenant(padm, &iamv1.DisableTenantRequest{Name: name})
			return err
		})
	require.NoError(t, errs[1], "停用总能成功")
	if errs[0] != nil {
		assert.Equal(t, "TENANT_DISABLED", authITErr(errs[0]).Reason(), "%v", errs[0])
	}

	_, err = x.tenants.EnableTenant(padm, &iamv1.EnableTenantRequest{Name: name})
	require.NoError(t, err)
	_, err = f.refresh(ctx, latest)
	assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "停用前建立的会话不能再刷新")
}

// authRaceITLoginVsDisableTenant（0031 移交）：持有租户行锁时并发 Login（正确口令）与 DisableTenant（写法同 T3 的
// tenantRaceIn）。登录会话事务的 tenant FOR SHARE 与停用的 FOR UPDATE 串行、无死锁：停用先提交时登录在锁内复核看到
// 租户已停用（TENANT_DISABLED，不建会话）；登录先提交时其会话的 created_at 早于 sessions_not_before，启用租户后用它刷新
// 得到 REFRESH_TOKEN_INVALID。
func authRaceITLoginVsDisableTenant(t *testing.T, x *tenantITEnv) {
	f := newAuthITFixture(t, x.e, "", nil)
	uid := f.user(t, "lten", nil)
	ctx := authITCtx(t, x.e, authITNewIP())
	padm := authRaceITPlatformAdmin(t, x)
	name := "tenants/" + f.tenant.String()
	var tokens *iamv1.AuthTokens
	errs := tenantRace(t, x, authRaceITTenantLock, []any{f.tenant}, true,
		func() error {
			var err error
			tokens, err = f.login(ctx, "lten", authITPassword)
			return err
		},
		func() error {
			_, err := x.tenants.DisableTenant(padm, &iamv1.DisableTenantRequest{Name: name})
			return err
		})
	require.NoError(t, errs[1], "停用总能成功")
	if errs[0] != nil {
		assert.Equal(t, "TENANT_DISABLED", authITErr(errs[0]).Reason(), "%v", errs[0])
		assert.Zero(t, sessionITCount(t, x.e, f.tenant, "user_id = ?", uid), "停用先提交时不建会话")
		return
	}
	s := f.session(t, authITSessionID(t, tokens))
	notBefore := cmdITScalar[time.Time](t, x.e.db, f.tenant, "SELECT sessions_not_before FROM tenant WHERE id = ?", f.tenant)
	assert.True(t, s.CreatedAt.Before(notBefore), "登录先提交：会话 %v 早于 sessions_not_before %v", s.CreatedAt, notBefore)

	_, err := x.tenants.EnableTenant(padm, &iamv1.EnableTenantRequest{Name: name})
	require.NoError(t, err)
	_, err = f.refresh(ctx, tokens.GetRefreshToken())
	assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "停用前建立的会话不能再刷新")
}
