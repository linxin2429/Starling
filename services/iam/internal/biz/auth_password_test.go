package biz_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 本人改密（ChangeAccountPassword）的测试（标识符带 account 前缀）。

const accountNewPassword = "N3w-Secret-Kiwi!"

// accountPwdKey 返回租户 tid（编码 code）中本人的登录状态键。
func accountPwdKey(tid uuid.UUID, code string) string {
	return authSubjectKey(biz.LoginSubject{TenantID: tid, TenantCode: code, Username: authUsername})
}

// accountPwdReads 登记只读快照与租户的读取（任意次数：被拒的用例可能在中途结束）。
func accountPwdReads(e *authEnv, tenant *biz.Tenant, user *biz.User, policy *biz.SecurityPolicy, s *biz.Session) {
	tid := tenant.ID
	e.users.EXPECT().GetUser(gomock.Any(), tid, authUserID, biz.LockNone).Return(user, nil).AnyTimes()
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tid).Return(policy, nil).AnyTimes()
	e.sessions.EXPECT().GetSession(gomock.Any(), tid, authOldSID, biz.LockNone).Return(s, nil).AnyTimes()
	e.tenants.EXPECT().GetTenant(gomock.Any(), tid).Return(tenant, nil).AnyTimes()
}

// TestAuthChangeAccountPasswordSuccess 断言本人改密成功：读取与锁顺序（只读快照 → 租户 → iam_user FOR UPDATE → session →
// 写入口令 → 吊销除当前会话外的全部会话 → 审计）、新口令按生效策略哈希且无需再改密、返回被吊销数、Auditor 1 次且操作者为
// 本人、不清除失败计数；代租户主体操作平台租户中的本人。
func TestAuthChangeAccountPasswordSuccess(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		tenant *biz.Tenant
		ctx    func(t *testing.T) context.Context
	}{
		{name: "本租户", tenant: authTenant(), ctx: func(t *testing.T) context.Context { return authSelf(t, nil) }},
		{
			name: "代租户主体取 htid", tenant: authPlatformTenant(),
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) {
					p.HomeTenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
				})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			tid := tc.tenant.ID
			user := authUser(tid)
			session := accountSession(tid)
			e.tenants.EXPECT().GetTenant(gomock.Any(), tid).Return(tc.tenant, nil)
			gomock.InOrder(
				e.users.EXPECT().GetUser(gomock.Any(), tid, authUserID, biz.LockNone).Return(user, nil),
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tid).Return(authPolicy(nil), nil),
				e.sessions.EXPECT().GetSession(gomock.Any(), tid, authOldSID, biz.LockNone).Return(session, nil),
				e.users.EXPECT().GetUser(gomock.Any(), tid, authUserID, biz.LockUpdate).Return(user.Clone(), nil),
				e.sessions.EXPECT().GetSession(gomock.Any(), tid, authOldSID, biz.LockNone).Return(session, nil),
				e.users.EXPECT().SetPassword(gomock.Any(), tid, authUserID, gomock.Any()).DoAndReturn(
					func(_ context.Context, _, _ uuid.UUID, c biz.PasswordChange) (*biz.User, error) {
						assert.Equal(t, "h:"+accountNewPassword, c.Hash)
						assert.False(t, c.ChangeRequired, "本人改密后无需再改")
						assert.Equal(t, []string{"h:" + accountNewPassword, "h:" + authPassword}, c.History)
						out := user.Clone()
						out.PasswordHash, out.PasswordHistory, out.Revision = c.Hash, c.History, 5
						return out, nil
					}),
				e.revoker.EXPECT().RevokeUserSessions(gomock.Any(), tid, authUserID, "password_changed", authOldSID).
					DoAndReturn(func(ctx context.Context, _, _ uuid.UUID, _ string, _ uuid.UUID) ([]uuid.UUID, error) {
						assert.Equal(t, "user:"+authUserID.String(), biz.CreatedBy(ctx), "操作者为本人")
						return []uuid.UUID{authOldSID2}, nil
					}),
				e.roles.EXPECT().SubjectRoles(gomock.Any(), tid, biz.SubjectUser, authUserID).Return(nil, nil),
			)
			e.recordAudits(1)

			n, err := e.uc().ChangeAccountPassword(tc.ctx(t), authPassword, accountNewPassword)
			require.NoError(t, err)
			assert.Equal(t, 1, n, "返回被吊销的会话数")
			assert.Equal(t, 1, e.tx.snapshots)
			assert.Equal(t, []uuid.UUID{tid}, e.tx.tenants, "一个写事务")
			assert.Equal(t, 2, e.hasher.verifies, "校验原口令 + 口令历史比对（历史中只有原口令）")
			assert.Equal(t, 1, e.hasher.hashes, "只有 Prepare 的一次哈希")
			assert.Equal(t, []string{"user:" + accountPwdKey(tid, tc.tenant.Code)}, e.limiter.calls)
			assert.Zero(t, e.state.calls["ClearFailures"], "不是登录，不清除失败计数")
			require.Len(t, e.events.events, 1)
			assert.Equal(t, biz.TokenRevoked{
				UserID: authUserID, SessionIDs: []uuid.UUID{authOldSID2}, Reason: biz.RevokePasswordChanged,
			}, e.events.events[0].Payload)
			require.Len(t, e.audits, 1)
			a := e.audits[0]
			assert.Equal(t, tid, a.TenantID)
			assert.Equal(t, "password_changed", a.Action)
			assert.Equal(t, "users/"+authUserID.String(), a.ResourceName)
			assert.Nil(t, a.Actor, "操作者取 context 中的本人")
			before, ok := a.Old.(*biz.UserView)
			require.True(t, ok)
			after, ok := a.New.(*biz.UserView)
			require.True(t, ok)
			assert.Equal(t, int64(4), before.User.Revision)
			assert.Equal(t, int64(5), after.User.Revision)
		})
	}
}

// TestAuthChangeAccountPasswordRejects 断言事务之前的拒绝：限流、锁定（Valkey 锁标记或库内）、Valkey 降级与 fail closed、
// 新口令与原口令相同或不合规、本人已禁用、当前会话已结束。被拒时不写口令、不审计。
func TestAuthChangeAccountPasswordRejects(t *testing.T) {
	t.Parallel()
	key := accountPwdKey(tenantA, authCode)
	cases := []struct {
		name     string
		ctx      func(t *testing.T) context.Context
		tenant   *biz.Tenant
		user     func(u *biz.User)
		session  func(s *biz.Session)
		setup    func(e *authEnv)
		newPw    string
		reason   string
		md       map[string]string
		errIs    error
		verifies int
	}{
		{
			name:   "登录名限流",
			setup:  func(e *authEnv) { e.limiter.errs["user:"+key] = authRateLimited() },
			reason: "RATE_LIMITED", md: map[string]string{"retry_after_ms": "1500"},
		},
		{
			name:   "Valkey 锁标记",
			setup:  func(e *authEnv) { e.state.locks[key] = authNow.Add(10 * time.Minute) },
			reason: "ACCOUNT_LOCKED", md: map[string]string{"retry_after_seconds": "600"},
		},
		{
			name: "库内锁定",
			user: func(u *biz.User) {
				until := authNow.Add(90 * time.Second)
				u.LockedUntil = &until
			},
			reason: "ACCOUNT_LOCKED", md: map[string]string{"retry_after_seconds": "90"},
		},
		{
			name:   "平台租户 Valkey 不可用",
			tenant: authPlatformTenant(),
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.TenantID = biz.PlatformTenantID.String() })
			},
			setup:  func(e *authEnv) { e.state.errs["LockedUntil"] = biz.ErrStateUnavailable },
			reason: "UNAVAILABLE", errIs: biz.ErrStateUnavailable,
		},
		{
			name:  "锁标记读取的其他错误原样返回",
			setup: func(e *authEnv) { e.state.errs["LockedUntil"] = errAuthBoom },
			errIs: errAuthBoom,
		},
		{
			name: "新口令与原口令相同", newPw: authPassword, verifies: 1,
			reason: "PASSWORD_POLICY_VIOLATED", md: map[string]string{"rule": biz.PasswordRuleReused},
		},
		{
			name: "新口令不合规", newPw: "password123!", verifies: 1,
			reason: "PASSWORD_POLICY_VIOLATED", md: map[string]string{"rule": biz.PasswordRuleWeak},
		},
		{
			name: "本人已禁用", user: func(u *biz.User) { u.State = biz.UserDisabled },
			reason: "USER_DISABLED",
		},
		{
			name: "当前会话已吊销",
			session: func(s *biz.Session) {
				at := authNow
				s.State, s.RevokedAt = biz.SessionRevoked, &at
			},
			reason: "USER_SESSION_NOT_FOUND", md: map[string]string{"session_id": authOldSID.String()},
		},
		{
			name: "主体没有会话",
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.SessionID = "" })
			},
			reason: "USER_SESSION_NOT_FOUND", md: map[string]string{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			tenant := tc.tenant
			if tenant == nil {
				tenant = authTenant()
			}
			user := authUser(tenant.ID)
			if tc.user != nil {
				tc.user(user)
			}
			session := accountSession(tenant.ID)
			if tc.session != nil {
				tc.session(session)
			}
			accountPwdReads(e, tenant, user, authPolicy(nil), session)
			if tc.setup != nil {
				tc.setup(e)
			}
			ctx := authSelf(t, nil)
			if tc.ctx != nil {
				ctx = tc.ctx(t)
			}
			newPw := tc.newPw
			if newPw == "" {
				newPw = accountNewPassword
			}

			_, err := e.uc().ChangeAccountPassword(ctx, authPassword, newPw)
			if tc.reason != "" {
				requireAuthReason(t, err, tc.reason, tc.md)
			}
			if tc.errIs != nil {
				require.ErrorIs(t, err, tc.errIs)
			}
			assert.Equal(t, tc.verifies, e.hasher.verifies)
			assert.Empty(t, e.tx.tenants, "不开写事务")
		})
	}
}

// TestAuthChangeAccountPasswordMismatch 断言原口令错误：计入失败次数（Valkey 与库内各一次）并返回 PASSWORD_MISMATCH，
// 不写登录日志、不计 IP 维度；对照 Login 的同类失败写一条登录日志并计 IP。
func TestAuthChangeAccountPasswordMismatch(t *testing.T) {
	t.Parallel()
	key := accountPwdKey(tenantA, authCode)
	t.Run("本人改密", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		accountPwdReads(e, authTenant(), authUser(tenantA), authPolicy(nil), accountSession(tenantA))
		e.failureRecorded(tenantA, 1)

		_, err := e.uc().ChangeAccountPassword(authSelf(t, nil), "wrong-password", accountNewPassword)
		requireAuthReason(t, err, "PASSWORD_MISMATCH", map[string]string{})
		assert.Equal(t, 1, e.state.failures[key])
		assert.Zero(t, e.state.calls["AddIPFailure"], "不计 IP")
		assert.Empty(t, e.logs, "不写登录日志")
		assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants, "失败计数的短事务")
		assert.Empty(t, e.metrics.attempts, "不记登录指标")
	})
	t.Run("对照：Login 的失败写日志并计 IP", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.recordLogs()
		e.knownTenant(authTenant())
		e.snapshot(tenantA, authPolicy(nil), authUser(tenantA))
		e.failureRecorded(tenantA, 1)

		_, err := e.uc().Login(t.Context(), authInput(func(in *biz.LoginInput) { in.Password = "wrong-password" }))
		requireAuthReason(t, err, "LOGIN_FAILED", nil)
		require.Len(t, e.logs, 1)
		assert.Equal(t, 1, e.state.ipFailures[authTrustedIP.String()])
	})
	t.Run("Valkey 不可用：改用进程内计数", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		accountPwdReads(e, authTenant(), authUser(tenantA), authPolicy(nil), accountSession(tenantA))
		e.failureRecorded(tenantA, 1)
		e.state.errs["LockedUntil"] = biz.ErrStateUnavailable

		_, err := e.uc().ChangeAccountPassword(authSelf(t, nil), "wrong-password", accountNewPassword)
		requireAuthReason(t, err, "PASSWORD_MISMATCH", nil)
		assert.Equal(t, 1, e.local.counts[key], "进程内计数")
		assert.Zero(t, e.state.calls["AddFailure"], "降级后不再写 Valkey")
		assert.Equal(t, 1, e.metrics.fallbacks["login_state"])
	})
	t.Run("失败计数事务出错原样返回", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		accountPwdReads(e, authTenant(), authUser(tenantA), authPolicy(nil), accountSession(tenantA))
		e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tenantA, authUserID, gomock.Any(), gomock.Any()).
			Return(nil, errAuthBoom)
		_, err := e.uc().ChangeAccountPassword(authSelf(t, nil), "wrong-password", accountNewPassword)
		require.ErrorIs(t, err, errAuthBoom)
	})
}

// TestAuthChangeAccountPasswordLockout 断言达到上限后锁定：第 max_failures 次错误写 Valkey 锁标记（同时清零计数）与
// 库内计数，之后即使口令正确也返回 ACCOUNT_LOCKED，且不再校验口令。
func TestAuthChangeAccountPasswordLockout(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	key := accountPwdKey(tenantA, authCode)
	policy := authPolicy(nil)
	lockout := e.bounds.Effective(policy, false).Lockout
	accountPwdReads(e, authTenant(), authUser(tenantA), policy, accountSession(tenantA))
	e.failureRecorded(tenantA, 1)
	e.state.failures[key] = lockout.MaxFailures - 1
	uc := e.uc()

	_, err := uc.ChangeAccountPassword(authSelf(t, nil), "wrong-password", accountNewPassword)
	requireAuthReason(t, err, "PASSWORD_MISMATCH", nil)
	assert.Equal(t, authNow.Add(lockout.LockDuration), e.state.locks[key], "写入锁标记")
	assert.NotContains(t, e.state.failures, key, "锁定时清零计数")

	_, err = uc.ChangeAccountPassword(authSelf(t, nil), authPassword, accountNewPassword)
	requireAuthReason(t, err, "ACCOUNT_LOCKED", nil)
	assert.Equal(t, 1, e.hasher.verifies, "锁定期内不校验口令")
}

// TestAuthChangeAccountPasswordTxRecheck 断言事务内复核：口令被并发修改 CONFLICT、本人在锁内已禁用 USER_DISABLED、当前会话在
// 锁内已结束 USER_SESSION_NOT_FOUND；三者都不写口令、不吊销、不审计。
func TestAuthChangeAccountPasswordTxRecheck(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		locked  func(u *biz.User)
		session func(s *biz.Session)
		reason  string
	}{
		{
			name: "口令被并发修改",
			locked: func(u *biz.User) {
				u.PasswordHash, u.PasswordHistory = "h:other", []string{"h:other", u.PasswordHash}
			},
			reason: "CONFLICT",
		},
		{name: "锁内本人已禁用", locked: func(u *biz.User) { u.State = biz.UserDisabled }, reason: "USER_DISABLED"},
		{
			name:    "锁内会话已过期",
			session: func(s *biz.Session) { s.AbsoluteExpireAt = authNow },
			reason:  "USER_SESSION_NOT_FOUND",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			user := authUser(tenantA)
			locked := user.Clone()
			if tc.locked != nil {
				tc.locked(locked)
			}
			inTx := accountSession(tenantA)
			if tc.session != nil {
				tc.session(inTx)
			}
			e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(authTenant(), nil)
			e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(authPolicy(nil), nil)
			gomock.InOrder(
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(user, nil),
				e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).
					Return(accountSession(tenantA), nil),
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(locked, nil),
				e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).Return(inTx, nil).
					MaxTimes(1),
			)

			_, err := e.uc().ChangeAccountPassword(authSelf(t, nil), authPassword, accountNewPassword)
			requireAuthReason(t, err, tc.reason, nil)
			assert.Empty(t, e.events.events)
		})
	}
}
