package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// authSelf 返回本人（租户 tenantA、会话 authOldSID）的用户主体 context；mutate 可调整主体。
func authSelf(t *testing.T, mutate func(p *principal.Principal)) context.Context {
	p := &principal.Principal{
		Type: principal.TypeUser, ID: authUserID.String(), Name: "Alice", TenantID: tenantA.String(),
		SessionID: authOldSID.String(),
	}
	if mutate != nil {
		mutate(p)
	}
	return principal.WithPrincipal(t.Context(), p)
}

// authEndedSession 返回已吊销（logout）的会话 authOldSID。
func authEndedSession(tid uuid.UUID) *biz.Session {
	s := authRefreshSession(tid)
	at := authNow
	s.State, s.RevokedAt, s.RevokeReason, s.Revision = biz.SessionRevoked, &at, "logout", 2
	return s
}

// TestAuthLogoutSelf 断言本人规则：没有主体 UNAUTHENTICATED；非用户主体或租户 / 用户标识非法 PERMISSION_DENIED；
// 主体没有会话或会话 ID 非法 USER_SESSION_NOT_FOUND；以上都不开事务。
func TestAuthLogoutSelf(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		ctx    func(t *testing.T) context.Context
		reason string
	}{
		{name: "没有主体", ctx: func(t *testing.T) context.Context { return t.Context() }, reason: errorx.ReasonUnauthenticated},
		{
			name: "应用主体",
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.Type = principal.TypeApp })
			},
			reason: errorx.ReasonPermissionDenied,
		},
		{
			name: "租户标识非法",
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.TenantID = "x" })
			},
			reason: errorx.ReasonPermissionDenied,
		},
		{
			name:   "用户标识非法",
			ctx:    func(t *testing.T) context.Context { return authSelf(t, func(p *principal.Principal) { p.ID = "x" }) },
			reason: errorx.ReasonPermissionDenied,
		},
		{
			name: "没有会话",
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.SessionID = "" })
			},
			reason: "USER_SESSION_NOT_FOUND",
		},
		{
			name: "会话标识非法",
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.SessionID = "x" })
			},
			reason: "USER_SESSION_NOT_FOUND",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			err := e.uc().Logout(tc.ctx(t))
			requireAuthReason(t, err, tc.reason, nil)
			assert.Empty(t, e.tx.tenants)
		})
	}
}

// TestAuthLogoutSuccess 断言注销：在本人租户（代租户主体取 htid）的一个事务内以本人吊销当前会话（原因 logout，发布
// token.revoked），写登录日志 logout 与审计 session.revoked（恰好 1 条，操作者为 context 中的本人，前值为 active）。
func TestAuthLogoutSuccess(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		tid  uuid.UUID
		ctx  func(t *testing.T) context.Context
	}{
		{name: "本租户", tid: tenantA, ctx: func(t *testing.T) context.Context { return authSelf(t, nil) }},
		{
			name: "代租户主体注销平台租户中的会话", tid: biz.PlatformTenantID,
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
			e.recordLogs()
			ended := authEndedSession(tc.tid)
			e.revoker.EXPECT().RevokeSessions(gomock.Any(), tc.tid, authUserID, []uuid.UUID{authOldSID}, "logout").
				DoAndReturn(func(ctx context.Context, _, _ uuid.UUID, ids []uuid.UUID, _ string) ([]uuid.UUID, error) {
					assert.Equal(t, "user:"+authUserID.String(), biz.CreatedBy(ctx))
					return ids, nil
				})
			e.sessions.EXPECT().GetSession(gomock.Any(), tc.tid, authOldSID, biz.LockNone).Return(ended, nil)
			e.users.EXPECT().GetUser(gomock.Any(), tc.tid, authUserID, biz.LockNone).Return(authUser(tc.tid), nil)
			e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, entries ...biz.AuditEntry) error {
					assert.Equal(t, "user:"+authUserID.String(), biz.CreatedBy(ctx), "操作者为本人")
					e.audits = append(e.audits, entries...)
					return nil
				}).Times(1)

			require.NoError(t, e.uc().Logout(tc.ctx(t)))
			assert.Equal(t, []uuid.UUID{tc.tid}, e.tx.tenants, "一个事务")
			require.Len(t, e.events.events, 1)
			assert.Equal(t, biz.TokenRevoked{
				UserID: authUserID, SessionIDs: []uuid.UUID{authOldSID}, Reason: biz.RevokeLogout,
			}, e.events.events[0].Payload)
			require.Len(t, e.logs, 1)
			assert.Equal(t, biz.LoginLogEntry{
				TenantID: tc.tid, UserID: authUserID, Username: authUsername, Event: biz.LoginEventLogout, Succeeded: true,
				SessionID: authOldSID, At: authNow, By: "user:" + authUserID.String(),
			}, e.logs[0])
			require.Len(t, e.audits, 1)
			a := e.audits[0]
			assert.Equal(t, tc.tid, a.TenantID)
			assert.Equal(t, "session", a.Entity)
			assert.Equal(t, "revoked", a.Action)
			assert.Equal(t, biz.SessionResourceType, a.ResourceType)
			assert.Equal(t, "users/"+authUserID.String()+"/sessions/"+authOldSID.String(), a.ResourceName)
			assert.Nil(t, a.Actor, "操作者取 context 中的本人")
			assert.Same(t, ended, a.New)
			before, ok := a.Old.(*biz.Session)
			require.True(t, ok)
			want := ended.Clone()
			want.State, want.RevokedAt, want.RevokeReason, want.Revision = biz.SessionActive, nil, "", 1
			assert.Equal(t, want, before)
		})
	}
}

// TestAuthLogoutEnded 断言会话已结束时幂等成功：不写日志、不审计（Auditor 0 次）、不发布事件；会话不属于本人或不存在
// 返回 USER_SESSION_NOT_FOUND（metadata session_id）。
func TestAuthLogoutEnded(t *testing.T) {
	t.Parallel()
	other := authEndedSession(tenantA)
	other.UserID = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e9")
	other.State, other.RevokedAt, other.RevokeReason = biz.SessionActive, nil, ""
	notFound := biz.ErrSessionNotFound.WithMetadata("session_id", authOldSID.String())
	cases := []struct {
		name    string
		session *biz.Session
		getErr  error
		reason  string
	}{
		{name: "已吊销", session: authEndedSession(tenantA)},
		{name: "已过期", session: func() *biz.Session {
			s := authRefreshSession(tenantA)
			s.State = biz.SessionExpired
			return s
		}()},
		{name: "不属于本人", session: other, reason: "USER_SESSION_NOT_FOUND"},
		{name: "不存在", getErr: notFound, reason: "USER_SESSION_NOT_FOUND"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			e.revoker.EXPECT().RevokeSessions(gomock.Any(), tenantA, authUserID, []uuid.UUID{authOldSID}, "logout").
				Return(nil, nil)
			e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).Return(tc.session, tc.getErr)
			e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Times(0)

			err := e.uc().Logout(authSelf(t, nil))
			if tc.reason == "" {
				require.NoError(t, err)
			} else {
				requireAuthReason(t, err, tc.reason, map[string]string{"session_id": authOldSID.String()})
			}
			assert.Empty(t, e.events.events)
		})
	}
}

// TestAuthLogoutErrors 断言事务内的错误原样返回。
func TestAuthLogoutErrors(t *testing.T) {
	t.Parallel()
	anyArg := gomock.Any()
	revoked := func(e *authEnv) {
		e.revoker.EXPECT().RevokeSessions(anyArg, tenantA, authUserID, anyArg, anyArg).
			Return([]uuid.UUID{authOldSID}, nil)
	}
	got := func(e *authEnv) {
		e.sessions.EXPECT().GetSession(anyArg, tenantA, authOldSID, biz.LockNone).
			Return(authEndedSession(tenantA), nil)
	}
	user := func(e *authEnv) {
		e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockNone).Return(authUser(tenantA), nil)
	}
	cases := []struct {
		name  string
		setup func(e *authEnv)
	}{
		{name: "吊销", setup: func(e *authEnv) {
			e.revoker.EXPECT().RevokeSessions(anyArg, tenantA, authUserID, anyArg, anyArg).Return(nil, errAuthBoom)
		}},
		{name: "读回会话", setup: func(e *authEnv) {
			revoked(e)
			e.sessions.EXPECT().GetSession(anyArg, tenantA, authOldSID, biz.LockNone).Return(nil, errAuthBoom)
		}},
		{name: "读用户", setup: func(e *authEnv) {
			revoked(e)
			got(e)
			e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockNone).Return(nil, errAuthBoom)
		}},
		{name: "登录日志", setup: func(e *authEnv) {
			revoked(e)
			got(e)
			user(e)
			e.logWrite.EXPECT().WriteLoginLog(anyArg, anyArg).Return(errAuthBoom)
		}},
		{name: "审计", setup: func(e *authEnv) {
			revoked(e)
			got(e)
			user(e)
			e.logWrite.EXPECT().WriteLoginLog(anyArg, anyArg).Return(nil)
			e.auditor.EXPECT().Record(anyArg, anyArg).Return(errAuthBoom)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAuthEnv(t)
			tc.setup(e)
			require.ErrorIs(t, e.uc().Logout(authSelf(t, nil)), errAuthBoom)
		})
	}
}
