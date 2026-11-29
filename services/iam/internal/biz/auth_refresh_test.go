package biz_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// authRefreshCur 是测试会话的当前 refresh 代数。
const authRefreshCur = 3

// authRefreshSalt 是测试会话的 MAC 盐（authFakeCodec 以前 4 字节作为 MAC）。
var authRefreshSalt = []byte("salt-0123456789abcdef0123456789ab")

// authRefreshSession 返回租户 tid 中用户 authUserID 的有效会话 authOldSID（当前代数 3，1 分钟前刷新，1 天前建立）。
func authRefreshSession(tid uuid.UUID) *biz.Session {
	return &biz.Session{
		ID: authOldSID, TenantID: tid, UserID: authUserID, State: biz.SessionActive, AuthMethods: []string{"pwd"},
		ClientIP: authTrustedIP, UserAgent: "Mozilla/5.0", RefreshSalt: authRefreshSalt,
		RefreshGeneration: authRefreshCur, RefreshedAt: authNow.Add(-time.Minute),
		IdleExpireAt: authNow.Add(time.Hour), AbsoluteExpireAt: authNow.Add(6 * 24 * time.Hour), Revision: 1,
		CreatedAt: authNow.Add(-24 * time.Hour), UpdatedAt: authNow.Add(-time.Minute),
		CreatedBy: "user:" + authUserID.String(), UpdatedBy: "user:" + authUserID.String(),
	}
}

// authRefreshRaw 返回会话 authOldSID 第 gen 代的 refresh token 文本。
func authRefreshRaw(t *testing.T, tid uuid.UUID, gen int64) string {
	t.Helper()
	raw, err := authFakeCodec{}.Encode(tid, authOldSID, gen, authRefreshSalt)
	require.NoError(t, err)
	return raw
}

// refreshPrecheck 登记 MAC 预检的无锁读取。
func (e *authEnv) refreshPrecheck(s *biz.Session) {
	e.sessions.EXPECT().GetSession(gomock.Any(), s.TenantID, s.ID, biz.LockNone).Return(s.Clone(), nil)
}

// authRefreshRows 是刷新事务加锁读取的行。
type authRefreshRows struct {
	tenant *biz.Tenant
	// user 为 nil 表示用户已删除。
	user    *biz.User
	session *biz.Session
	policy  *biz.SecurityPolicy
}

// refreshRows 登记刷新事务的加锁读取（tenant FOR SHARE → iam_user FOR SHARE → session FOR UPDATE → 策略）。
func (e *authEnv) refreshRows(r authRefreshRows) {
	tid := r.tenant.ID
	e.auth.EXPECT().ShareTenant(gomock.Any(), tid).Return(r.tenant, nil)
	if r.user == nil {
		e.users.EXPECT().GetUser(gomock.Any(), tid, authUserID, biz.LockShare).Return(nil, biz.ErrUserNotFound)
	} else {
		e.users.EXPECT().GetUser(gomock.Any(), tid, authUserID, biz.LockShare).Return(r.user, nil)
	}
	e.sessions.EXPECT().GetSession(gomock.Any(), tid, r.session.ID, biz.LockUpdate).Return(r.session.Clone(), nil)
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tid).Return(r.policy, nil)
}

// refreshClaims 登记签发声明的两次读取（先 pv 后角色）。
func (e *authEnv) refreshClaims(tid uuid.UUID) {
	e.settings.EXPECT().GetTenantSetting(gomock.Any(), tid).
		Return(&biz.TenantSetting{TenantID: tid, PermVersion: 11}, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tid, biz.SubjectUser, authUserID).Return(nil, nil)
}

// refreshRotated 登记一次轮换并返回写入的参数（generation、refreshedAt、idle、absolute）。
func (e *authEnv) refreshRotated(tid uuid.UUID, got *authRotation) {
	e.sessions.EXPECT().RotateSession(gomock.Any(), tid, authOldSID, gomock.Any(), gomock.Any(), gomock.Any(),
		gomock.Any()).DoAndReturn(func(ctx context.Context, _, _ uuid.UUID, gen int64, at, idle, abs time.Time) error {
		require.Equal(e.t, "user:"+authUserID.String(), biz.CreatedBy(ctx), "轮换在被认证用户之下写入")
		*got = authRotation{gen: gen, refreshedAt: at, idle: idle, absolute: abs}
		return nil
	})
}

// authRotation 是 RotateSession 收到的参数。
type authRotation struct {
	gen                         int64
	refreshedAt, idle, absolute time.Time
}

// refreshReplayed 登记重放时以 system:iam 吊销会话。
func (e *authEnv) refreshReplayed(tid uuid.UUID) {
	e.revoker.EXPECT().RevokeSessions(gomock.Any(), tid, authUserID, []uuid.UUID{authOldSID}, "refresh_token_reused").
		DoAndReturn(func(ctx context.Context, _, _ uuid.UUID, ids []uuid.UUID, _ string) ([]uuid.UUID, error) {
			require.Equal(e.t, "system:iam", biz.CreatedBy(ctx), "重放的吊销以 system:iam 执行")
			return ids, nil
		})
}

// TestAuthRefreshPrecheck 断言加锁事务之前的判定：格式错误（含 kid 未配置，Decode 同样返回 REFRESH_TOKEN_INVALID）不开
// 任何事务、不调用会话限流；MAC 不符或会话不存在不调用会话限流、不开写事务（不取任何行锁）；会话限流超限不开写事务；
// 来源不可信时先按对端地址限流。
func TestAuthRefreshPrecheck(t *testing.T) {
	t.Parallel()
	forged := "rt:" + tenantA.String() + ":" + authOldSID.String() + ":3:xxxx"
	cases := []struct {
		name   string
		raw    string
		client biz.ClientMeta
		setup  func(e *authEnv)
		reason string
		// snapshots 为只读快照次数；limiter 为限流调用序列。
		snapshots int
		limiter   []string
		metric    []string
	}{
		{
			name: "格式错误", raw: "garbage", client: authTrusted, reason: "REFRESH_TOKEN_INVALID",
			metric: []string{"invalid"},
		},
		{
			name: "代数非法", raw: "rt:" + tenantA.String() + ":" + authOldSID.String() + ":0:salt",
			client: authTrusted, reason: "REFRESH_TOKEN_INVALID", metric: []string{"invalid"},
		},
		{
			name: "MAC 不符", raw: forged, client: authTrusted,
			setup:  func(e *authEnv) { e.refreshPrecheck(authRefreshSession(tenantA)) },
			reason: "REFRESH_TOKEN_INVALID", snapshots: 1, metric: []string{"invalid"},
		},
		{
			name: "会话不存在", raw: authRefreshRaw(t, tenantA, authRefreshCur), client: authTrusted,
			setup: func(e *authEnv) {
				e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).
					Return(nil, biz.ErrSessionNotFound)
			},
			reason: "REFRESH_TOKEN_INVALID", snapshots: 1, metric: []string{"invalid"},
		},
		{
			name: "会话限流超限", raw: authRefreshRaw(t, tenantA, authRefreshCur), client: authTrusted,
			setup: func(e *authEnv) {
				e.refreshPrecheck(authRefreshSession(tenantA))
				e.limiter.errs["refresh:"+authOldSID.String()] = authRateLimited()
			},
			reason: errorx.ReasonRateLimited, snapshots: 1, limiter: []string{"refresh:" + authOldSID.String()},
			metric: []string{"invalid"},
		},
		{
			name: "不可信来源限流", raw: authRefreshRaw(t, tenantA, authRefreshCur), client: authUntrusted,
			setup:  func(e *authEnv) { e.limiter.errs["untrusted:10.0.0.9"] = authRateLimited() },
			reason: errorx.ReasonRateLimited, limiter: []string{"untrusted:10.0.0.9"}, metric: []string{"invalid"},
		},
		{
			name: "不可信来源的伪造令牌", raw: forged, client: authUntrusted,
			setup:  func(e *authEnv) { e.refreshPrecheck(authRefreshSession(tenantA)) },
			reason: "REFRESH_TOKEN_INVALID", snapshots: 1, limiter: []string{"untrusted:10.0.0.9"},
			metric: []string{"invalid"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			if tc.setup != nil {
				tc.setup(e)
			}
			_, err := e.uc().Refresh(t.Context(), tc.raw, tc.client)
			requireAuthReason(t, err, tc.reason, nil)
			assert.Equal(t, tc.snapshots, e.tx.snapshots)
			assert.Empty(t, e.tx.tenants, "不开写事务")
			assert.Equal(t, tc.limiter, e.limiter.calls)
			assert.Equal(t, tc.metric, e.metrics.refreshed)
			assert.Empty(t, e.metrics.issued)
		})
	}
}

// TestAuthRefreshPrecheckErrors 断言预检与限流的非拒绝错误原样返回、不计指标。
func TestAuthRefreshPrecheckErrors(t *testing.T) {
	t.Parallel()
	t.Run("快照读取失败", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).Return(nil, errAuthBoom)
		_, err := e.uc().Refresh(t.Context(), authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
		require.ErrorIs(t, err, errAuthBoom)
		assert.Empty(t, e.limiter.calls)
		assert.Empty(t, e.metrics.refreshed)
	})
	t.Run("限流参数错误", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.refreshPrecheck(authRefreshSession(tenantA))
		e.limiter.errs["refresh:"+authOldSID.String()] = errAuthBoom
		_, err := e.uc().Refresh(t.Context(), authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
		require.ErrorIs(t, err, errAuthBoom)
		assert.Empty(t, e.tx.tenants)
		assert.Empty(t, e.metrics.refreshed)
	})
}

// TestAuthRefreshLockOrder 断言读取与锁顺序：GetSession(LockNone) → AllowRefresh → ShareTenant → GetUser(LockShare) →
// GetSession(LockUpdate) → 策略 → RotateSession → GetTenantSetting → SubjectRoles（先 pv 后角色）。
func TestAuthRefreshLockOrder(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	anyArg := gomock.Any()
	s := authRefreshSession(tenantA)
	refreshCall := []string{"refresh:" + authOldSID.String()}
	gomock.InOrder(
		e.sessions.EXPECT().GetSession(anyArg, tenantA, authOldSID, biz.LockNone).DoAndReturn(
			func(context.Context, uuid.UUID, uuid.UUID, biz.LockMode) (*biz.Session, error) {
				assert.Empty(t, e.limiter.calls, "MAC 预检先于会话限流")
				return s.Clone(), nil
			}),
		e.auth.EXPECT().ShareTenant(anyArg, tenantA).DoAndReturn(
			func(context.Context, uuid.UUID) (*biz.Tenant, error) {
				assert.Equal(t, refreshCall, e.limiter.calls, "会话限流先于加锁事务")
				return authTenant(), nil
			}),
		e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockShare).Return(authUser(tenantA), nil),
		e.sessions.EXPECT().GetSession(anyArg, tenantA, authOldSID, biz.LockUpdate).Return(s.Clone(), nil),
		e.policies.EXPECT().GetSecurityPolicy(anyArg, tenantA).Return(authPolicy(nil), nil),
		e.sessions.EXPECT().RotateSession(anyArg, tenantA, authOldSID, int64(authRefreshCur+1), authNow, anyArg,
			anyArg).Return(nil),
		e.settings.EXPECT().GetTenantSetting(anyArg, tenantA).Return(&biz.TenantSetting{PermVersion: 3}, nil),
		e.roles.EXPECT().SubjectRoles(anyArg, tenantA, biz.SubjectUser, authUserID).Return(nil, nil),
	)
	_, err := e.uc().Refresh(t.Context(), authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants, "一个写事务，租户取自令牌")
}

// TestAuthRefreshRotate 断言轮换：代数 +1、refreshed_at 为当前时间、空闲超时按当前策略、绝对超时取登录时与当前策略中
// 较早者（收紧时缩短、放宽时不延长）；签发的声明与 refresh token；指标 rotated 与签发计数；不写登录日志与审计。
func TestAuthRefreshRotate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		session func(s *biz.Session)
		policy  func(p *biz.SecurityPolicy)
		tenant  func(t *biz.Tenant)
		client  biz.ClientMeta
		idle    time.Time
		abs     time.Time
	}{
		{
			name: "默认策略", client: authTrusted, idle: authNow.Add(2 * time.Hour),
			abs: authNow.Add(6 * 24 * time.Hour),
		},
		{
			name:   "空闲超时按当前策略",
			policy: func(p *biz.SecurityPolicy) { p.Session.IdleTimeout = 30 * time.Minute },
			client: authTrusted, idle: authNow.Add(30 * time.Minute), abs: authNow.Add(6 * 24 * time.Hour),
		},
		{
			name:   "策略收紧时绝对超时缩短",
			policy: func(p *biz.SecurityPolicy) { p.Session.AbsoluteTimeout = 2 * 24 * time.Hour },
			client: authTrusted, idle: authNow.Add(2 * time.Hour), abs: authNow.Add(24 * time.Hour),
		},
		{
			name:    "策略放宽时绝对超时不延长",
			session: func(s *biz.Session) { s.AbsoluteExpireAt = authNow.Add(3 * time.Hour) },
			policy:  func(p *biz.SecurityPolicy) { p.Session.AbsoluteTimeout = 30 * 24 * time.Hour },
			client:  authTrusted, idle: authNow.Add(2 * time.Hour), abs: authNow.Add(3 * time.Hour),
		},
		{
			name: "停用时刻 + 5 秒余量恰好等于会话建立时间", client: authTrusted,
			tenant: func(t *biz.Tenant) {
				snb := authNow.Add(-24*time.Hour - biz.AuthSessionsNotBeforeSkew)
				t.SessionsNotBefore = &snb
			},
			idle: authNow.Add(2 * time.Hour), abs: authNow.Add(6 * 24 * time.Hour),
		},
		{
			name: "白名单内的可信来源",
			policy: func(p *biz.SecurityPolicy) {
				p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")}
			},
			client: authTrusted, idle: authNow.Add(2 * time.Hour), abs: authNow.Add(6 * 24 * time.Hour),
		},
		{
			name: "白名单为空时不可信来源放行", client: authUntrusted, idle: authNow.Add(2 * time.Hour),
			abs: authNow.Add(6 * 24 * time.Hour),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			s := authRefreshSession(tenantA)
			if tc.session != nil {
				tc.session(s)
			}
			tenant := authTenant()
			if tc.tenant != nil {
				tc.tenant(tenant)
			}
			e.refreshPrecheck(s)
			e.refreshRows(authRefreshRows{tenant: tenant, user: authUser(tenantA), session: s, policy: authPolicy(tc.policy)})
			var rot authRotation
			e.refreshRotated(tenantA, &rot)
			e.refreshClaims(tenantA)

			tokens, err := e.uc().Refresh(authPrincipalCtx(t), authRefreshRaw(t, tenantA, authRefreshCur), tc.client)
			require.NoError(t, err)
			assert.Equal(t, authRotation{gen: authRefreshCur + 1, refreshedAt: authNow, idle: tc.idle, absolute: tc.abs},
				rot)
			assert.Equal(t, authRefreshRaw(t, tenantA, authRefreshCur+1), tokens.RefreshToken)
			wantExp := tc.idle
			if tc.abs.Before(wantExp) {
				wantExp = tc.abs
			}
			assert.Equal(t, wantExp, tokens.RefreshExpireAt)
			assert.Equal(t, "at:"+authOldSID.String(), tokens.AccessToken)
			assert.Equal(t, authOldSID, tokens.SessionID)
			assert.Equal(t, authUserID, tokens.UserID)
			assert.Equal(t, tenantA, tokens.TenantID)
			require.Len(t, e.signer.claims, 1)
			c := e.signer.claims[0]
			assert.Equal(t, int64(11), c.PermVersion)
			assert.Equal(t, int64(7), c.UserVersion)
			assert.Equal(t, authOldSID, c.SessionID)
			assert.Equal(t, []string{"rotated"}, e.metrics.refreshed)
			assert.Equal(t, map[string]int{"access": 1, "refresh": 1}, e.metrics.issued)
			assert.Empty(t, e.metrics.attempts, "刷新不计登录指标")
		})
	}
}

// TestAuthRefreshGrace 断言宽限：轮换后宽限期内（含边界）重复提交上一代令牌得到与轮换返回值相同的 refresh 文本，
// 不写库、不吊销，指标 grace_reissued。
func TestAuthRefreshGrace(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	s := authRefreshSession(tenantA)
	e.refreshPrecheck(s)
	e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
	var rot authRotation
	e.refreshRotated(tenantA, &rot)
	e.refreshClaims(tenantA)
	old := authRefreshRaw(t, tenantA, authRefreshCur)
	first, err := e.uc().Refresh(t.Context(), old, authTrusted)
	require.NoError(t, err)

	// 轮换后的会话状态；推进到宽限期边界（now − refreshed_at = reuse_grace）后重复提交同一令牌。
	rotated := s.Clone()
	rotated.RefreshGeneration, rotated.RefreshedAt, rotated.IdleExpireAt = rot.gen, rot.refreshedAt, rot.idle
	e.clk.Advance(5 * time.Second)
	e.refreshPrecheck(rotated)
	e.refreshRows(authRefreshRows{
		tenant: authTenant(), user: authUser(tenantA), session: rotated, policy: authPolicy(nil),
	})
	e.refreshClaims(tenantA)
	second, err := e.uc().Refresh(t.Context(), old, authTrusted)
	require.NoError(t, err)
	assert.Equal(t, first.RefreshToken, second.RefreshToken, "宽限期内得到相同的 refresh token")
	assert.Equal(t, []string{"rotated", "grace_reissued"}, e.metrics.refreshed)
	assert.Equal(t, map[string]int{"access": 2, "refresh": 2}, e.metrics.issued)
	assert.Len(t, e.signer.claims, 2, "访问令牌重新签发")
	assert.Empty(t, e.events.events, "不吊销")
}

// authRefreshRejectCase 是加锁复核后的一个拒绝分支。
type authRefreshRejectCase struct {
	name    string
	tid     uuid.UUID
	gen     int64
	session func(s *biz.Session)
	tenant  func(t *biz.Tenant)
	user    func(u *biz.User)
	deleted bool
	policy  func(p *biz.SecurityPolicy)
	bounds  func(b *biz.PolicyBounds)
	client  biz.ClientMeta
	reason  string
	// replay 为 true 表示期望以重放处理（吊销 + 登录日志 + REUSED）。
	replay bool
}

// authRefreshRejectCases 返回加锁复核后的拒绝分支。
func authRefreshRejectCases() []authRefreshRejectCase {
	outside := func(p *biz.SecurityPolicy) {
		p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	}
	disabled := func(t *biz.Tenant) { t.State = biz.TenantDisabled }
	userDisabled := func(u *biz.User) { u.State = biz.UserDisabled }
	stale := func(s *biz.Session) { s.RefreshedAt = authNow.Add(-5*time.Second - time.Nanosecond) }
	const invalid, reused = "REFRESH_TOKEN_INVALID", "REFRESH_TOKEN_REUSED"
	return []authRefreshRejectCase{
		{name: "会话已吊销", session: func(s *biz.Session) { s.State = biz.SessionRevoked }, reason: invalid},
		{name: "会话已落库过期", session: func(s *biz.Session) { s.State = biz.SessionExpired }, reason: invalid},
		{name: "空闲超时已到", session: func(s *biz.Session) { s.IdleExpireAt = authNow }, reason: invalid},
		{name: "绝对超时已到", session: func(s *biz.Session) { s.AbsoluteExpireAt = authNow }, reason: invalid},
		{
			name: "策略收紧后绝对超时已到", policy: func(p *biz.SecurityPolicy) { p.Session.AbsoluteTimeout = 24 * time.Hour },
			reason: invalid,
		},
		{name: "代数大于当前", gen: authRefreshCur + 1, reason: invalid},
		{name: "已结束会话上的旧代令牌不按重放处理", gen: 1, session: func(s *biz.Session) { s.State = biz.SessionRevoked }, reason: invalid},
		{name: "租户停用", tenant: disabled, reason: "TENANT_DISABLED"},
		{
			name: "会话建立于停用之前（5 秒余量内）", reason: invalid,
			tenant: func(t *biz.Tenant) {
				snb := authNow.Add(-24*time.Hour - biz.AuthSessionsNotBeforeSkew + time.Nanosecond)
				t.SessionsNotBefore = &snb
			},
		},
		{name: "用户已删除", deleted: true, reason: invalid},
		{name: "用户禁用", user: userDisabled, reason: "USER_DISABLED"},
		{name: "白名单外", policy: outside, reason: "LOGIN_IP_DENIED"},
		{name: "不可信来源且白名单非空", policy: outside, client: authUntrusted, reason: "LOGIN_IP_DENIED"},
		{
			name: "平台租户强制白名单", tid: biz.PlatformTenantID, reason: "LOGIN_IP_DENIED",
			// 平台租户的绝对超时不超过 8 小时：会话 1 小时前建立。
			session: func(s *biz.Session) { s.CreatedAt = authNow.Add(-time.Hour) },
			bounds:  func(b *biz.PolicyBounds) { b.Platform.RequireLoginAllowlist = true },
		},
		{name: "上一代超出宽限", gen: authRefreshCur - 1, session: stale, reason: reused, replay: true},
		{name: "更旧的代数", gen: authRefreshCur - 2, reason: reused, replay: true},
		{name: "租户停用期间重放", gen: authRefreshCur - 2, tenant: disabled, reason: reused, replay: true},
		{name: "用户禁用期间重放", gen: authRefreshCur - 1, session: stale, user: userDisabled, reason: reused, replay: true},
		{name: "白名单外重放", gen: authRefreshCur - 2, policy: outside, reason: reused, replay: true},
	}
}

// TestAuthRefreshRejects 断言加锁复核后的判定：会话状态 / 过期与代数先于租户 / 用户 / IP 判定；重放（白名单外、租户停用、
// 用户禁用期间同样）以 system:iam 吊销会话、写登录日志并提交后返回 REUSED；其余拒绝计 invalid、不写库、不写日志。
func TestAuthRefreshRejects(t *testing.T) {
	t.Parallel()
	for _, tc := range authRefreshRejectCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			if tc.bounds != nil {
				tc.bounds(&e.bounds)
			}
			tid, tenant := tenantA, authTenant()
			if tc.tid == biz.PlatformTenantID {
				tid, tenant = biz.PlatformTenantID, authPlatformTenant()
			}
			if tc.tenant != nil {
				tc.tenant(tenant)
			}
			s := authRefreshSession(tid)
			if tc.session != nil {
				tc.session(s)
			}
			user := authUser(tid)
			if tc.user != nil {
				tc.user(user)
			}
			if tc.deleted {
				user = nil
			}
			gen, client := tc.gen, tc.client
			if gen == 0 {
				gen = authRefreshCur
			}
			if client == (biz.ClientMeta{}) {
				client = authTrusted
			}
			e.refreshPrecheck(s)
			e.refreshRows(authRefreshRows{tenant: tenant, user: user, session: s, policy: authPolicy(tc.policy)})
			if tc.replay {
				e.recordLogs()
				e.refreshReplayed(tid)
			}

			_, err := e.uc().Refresh(authPrincipalCtx(t), authRefreshRaw(t, tid, gen), client)
			requireAuthReason(t, err, tc.reason, map[string]string{})
			assert.Equal(t, []uuid.UUID{tid}, e.tx.tenants)
			assert.Empty(t, e.metrics.issued)
			assert.Empty(t, e.signer.claims)
			if !tc.replay {
				assert.Equal(t, []string{"invalid"}, e.metrics.refreshed)
				assert.Empty(t, e.events.events)
				return
			}
			assert.Equal(t, []string{"reused"}, e.metrics.refreshed)
			require.Len(t, e.events.events, 1)
			assert.Equal(t, biz.TokenRevoked{
				UserID: authUserID, SessionIDs: []uuid.UUID{authOldSID}, Reason: biz.RevokeRefreshTokenReused,
			}, e.events.events[0].Payload)
			require.Len(t, e.logs, 1)
			assert.Equal(t, biz.LoginLogEntry{
				TenantID: tid, UserID: authUserID, Username: authUsername, Event: biz.LoginEventRefreshTokenReused,
				FailureReason: "refresh_token_reused", ClientIP: client.IP, UserAgent: client.UserAgent,
				SessionID: authOldSID, At: authNow, By: "system:iam",
			}, e.logs[0])
			assert.Equal(t, []string{"system:iam"}, e.logCtxBy)
		})
	}
}

// TestAuthRefreshMissingRows 断言加锁读取时租户或会话已不存在（期间被删除）返回 REFRESH_TOKEN_INVALID、不签发。
func TestAuthRefreshMissingRows(t *testing.T) {
	t.Parallel()
	t.Run("租户不存在", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.refreshPrecheck(authRefreshSession(tenantA))
		e.auth.EXPECT().ShareTenant(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
		_, err := e.uc().Refresh(t.Context(), authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
		requireAuthReason(t, err, "REFRESH_TOKEN_INVALID", nil)
		assert.Equal(t, []string{"invalid"}, e.metrics.refreshed)
	})
	t.Run("会话期间被删除", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.refreshPrecheck(authRefreshSession(tenantA))
		e.auth.EXPECT().ShareTenant(gomock.Any(), tenantA).Return(authTenant(), nil)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockShare).Return(authUser(tenantA), nil)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockUpdate).
			Return(nil, biz.ErrSessionNotFound)
		_, err := e.uc().Refresh(t.Context(), authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
		requireAuthReason(t, err, "REFRESH_TOKEN_INVALID", nil)
		assert.Equal(t, []string{"invalid"}, e.metrics.refreshed)
	})
}

// TestAuthRefreshTxErrors 断言事务内的数据库错误原样返回、不计刷新指标、不签发。
func TestAuthRefreshTxErrors(t *testing.T) {
	t.Parallel()
	anyArg := gomock.Any()
	cases := []struct {
		name  string
		setup func(e *authEnv, s *biz.Session)
	}{
		{name: "ShareTenant", setup: func(e *authEnv, _ *biz.Session) {
			e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(nil, errAuthBoom)
		}},
		{name: "GetUser", setup: func(e *authEnv, _ *biz.Session) {
			e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(authTenant(), nil)
			e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockShare).Return(nil, errAuthBoom)
		}},
		{name: "GetSession", setup: func(e *authEnv, _ *biz.Session) {
			e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(authTenant(), nil)
			e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockShare).Return(authUser(tenantA), nil)
			e.sessions.EXPECT().GetSession(anyArg, tenantA, authOldSID, biz.LockUpdate).Return(nil, errAuthBoom)
		}},
		{name: "GetSecurityPolicy", setup: func(e *authEnv, s *biz.Session) {
			e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(authTenant(), nil)
			e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockShare).Return(authUser(tenantA), nil)
			e.sessions.EXPECT().GetSession(anyArg, tenantA, authOldSID, biz.LockUpdate).Return(s.Clone(), nil)
			e.policies.EXPECT().GetSecurityPolicy(anyArg, tenantA).Return(nil, errAuthBoom)
		}},
		{name: "RotateSession", setup: func(e *authEnv, s *biz.Session) {
			e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
			e.sessions.EXPECT().RotateSession(anyArg, tenantA, authOldSID, anyArg, anyArg, anyArg, anyArg).
				Return(errAuthBoom)
		}},
		{name: "GetTenantSetting", setup: func(e *authEnv, s *biz.Session) {
			e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
			e.sessions.EXPECT().RotateSession(anyArg, tenantA, authOldSID, anyArg, anyArg, anyArg, anyArg).Return(nil)
			e.settings.EXPECT().GetTenantSetting(anyArg, tenantA).Return(nil, errAuthBoom)
		}},
		{name: "Sign", setup: func(e *authEnv, s *biz.Session) {
			e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
			e.sessions.EXPECT().RotateSession(anyArg, tenantA, authOldSID, anyArg, anyArg, anyArg, anyArg).Return(nil)
			e.refreshClaims(tenantA)
			e.signer.err = errAuthBoom
		}},
		{name: "重放吊销", setup: func(e *authEnv, s *biz.Session) {
			s.RefreshGeneration = authRefreshCur + 2
			e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
			e.revoker.EXPECT().RevokeSessions(anyArg, tenantA, authUserID, anyArg, anyArg).Return(nil, errAuthBoom)
		}},
		{name: "重放日志", setup: func(e *authEnv, s *biz.Session) {
			s.RefreshGeneration = authRefreshCur + 2
			e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
			e.refreshReplayed(tenantA)
			e.logWrite.EXPECT().WriteLoginLog(anyArg, anyArg).Return(errAuthBoom)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			s := authRefreshSession(tenantA)
			e.refreshPrecheck(s)
			tc.setup(e, s)
			_, err := e.uc().Refresh(t.Context(), authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
			require.ErrorIs(t, err, errAuthBoom)
			assert.Empty(t, e.metrics.refreshed)
			assert.Empty(t, e.metrics.issued)
		})
	}
}
