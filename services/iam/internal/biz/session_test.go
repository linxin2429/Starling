package biz_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

// TestSessionAudit 断言会话审计（padm 登录的 session.created）：实体、资源类型与资源名、只有后值、ChangedFields 留空
// 由审计组件比较生成、操作者为被认证用户本人（含会话 ID）。
func TestSessionAudit(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.recordAudits(1)
	user := authUser(biz.PlatformTenantID)
	e.platform(authPolicy(nil), user)
	e.captcha()
	padm := &biz.Role{
		ID: authRoleID, Code: biz.TemplatePlatformSuperAdmin, TemplateCode: biz.TemplatePlatformSuperAdmin,
		DataScope: biz.DataScopeAll,
	}
	e.session(authSessionSetup{tenant: authPlatformTenant(), roles: []*biz.Role{padm}}, user)

	tokens, err := e.uc().Login(t.Context(), authInput(func(in *biz.LoginInput) {
		in.TenantCode = biz.PlatformTenantCode
		authWithCaptcha(in)
	}))
	require.NoError(t, err)
	require.Len(t, e.audits, 1)
	a := e.audits[0]
	s, ok := a.New.(*biz.Session)
	require.True(t, ok)
	assert.Same(t, e.inserted[0], s)
	assert.Nil(t, a.Old)
	assert.Nil(t, a.ChangedFields)
	assert.Equal(t, biz.AuditEntry{
		TenantID: biz.PlatformTenantID, Entity: "session", Action: "created", ResourceType: biz.SessionResourceType,
		ResourceName: "users/" + authUserID.String() + "/sessions/" + tokens.SessionID.String(), New: s,
		Actor: &biz.Actor{
			Type: principal.TypeUser, ID: authUserID.String(), DisplayName: "Alice", TenantID: biz.PlatformTenantID.String(),
			SessionID: tokens.SessionID.String(),
		},
	}, a)
}

// 管理员会话用例（SessionService）的测试环境：复用用户用例的调用方与仓储 mock，另加会话仓储 mock。

var (
	sessionTestSID   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f1")
	sessionOtherUser = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f2")
)

type sessionUsecaseEnv struct {
	*userEnv

	repo *mock.MockSessionRepo
	su   *biz.SessionUsecase
}

func newSessionUsecaseEnv(t *testing.T) *sessionUsecaseEnv {
	t.Helper()
	u := newUserEnv(t)
	e := &sessionUsecaseEnv{userEnv: u, repo: mock.NewMockSessionRepo(gomock.NewController(t))}
	e.su = biz.NewSessionUsecase(biz.SessionDeps{
		Tx: u.tx, Callers: biz.NewCallerResolver(u.tx, u.roles, u.deps), Grants: biz.NewGrantChecker(u.cat),
		Users: u.users, Sessions: e.repo, Versions: biz.NewVersions(u.vrepo, u.sessions, u.apps, u.events, nil),
		Auditor: u.auditor, Clock: clock.NewFake(userNow),
	})
	return e
}

// sessionFixture 返回用户 uid 的有效会话（一小时前登录，未过期）。
func sessionFixture(uid uuid.UUID) *biz.Session {
	return &biz.Session{
		ID: sessionTestSID, TenantID: tenantA, UserID: uid, State: biz.SessionActive, AuthMethods: []string{"pwd"},
		RefreshSalt: []byte("salt"), RefreshGeneration: 2, RefreshedAt: userNow.Add(-time.Hour),
		IdleExpireAt: userNow.Add(time.Hour), AbsoluteExpireAt: userNow.Add(8 * time.Hour), Revision: 1,
		CreatedAt: userNow.Add(-time.Hour), UpdatedAt: userNow.Add(-time.Hour), CreatedBy: "user:" + uid.String(),
	}
}

// sessionRevokedFixture 返回已被强制下线的会话（吊销语句之后读回的值）。
func sessionRevokedFixture(uid uuid.UUID) *biz.Session {
	s := sessionFixture(uid)
	at := userNow
	s.State, s.RevokedAt, s.RevokeReason, s.Revision = biz.SessionRevoked, &at, "force_logout", 2
	return s
}

// requireSessionNotFound 断言 USER_SESSION_NOT_FOUND 与 metadata（期望为空时断言没有 metadata）。
func requireSessionNotFound(t *testing.T, err error, md map[string]string) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, "USER_SESSION_NOT_FOUND", errorx.ReasonOf(err), "%v", err)
	if len(md) == 0 {
		assert.Empty(t, errorx.From(err).Metadata())
		return
	}
	assert.Equal(t, md, errorx.From(err).Metadata())
}

// TestSessionVisibility 断言目标用户的可见性只有一种判定（sessionTargetVisible）：Get、Revoke 与 List（具体用户）
// 对同一调用方与目标给出一致的结果；不可见返回 USER_SESSION_NOT_FOUND（Get / Revoke 带 session_id，List 不带），
// 且不读会话列表、不吊销。
func TestSessionVisibility(t *testing.T) {
	t.Parallel()
	inDeptB := func() *biz.User { return userWith(userTarget(), func(u *biz.User) { u.DepartmentID = userDeptB }) }
	byOther := func() *biz.User { return userWith(userTarget(), func(u *biz.User) { u.CreatedBy = "user:other" }) }
	cases := []struct {
		name    string
		caller  func(e *userEnv) context.Context
		target  func() *biz.User
		visible bool
	}{
		{name: "ALL", caller: (*userEnv).admin, target: userTarget, visible: true},
		{name: "padm 代租户", caller: (*userEnv).padm, target: inDeptB, visible: true},
		{name: "本部门范围内", caller: (*userEnv).deptAdmin, target: userTarget, visible: true},
		{name: "本部门范围外", caller: (*userEnv).deptAdmin, target: inDeptB},
		{name: "SELF 自己创建的用户", caller: (*userEnv).self, target: userTarget, visible: true},
		{name: "SELF 他人创建的用户", caller: (*userEnv).self, target: byOther},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/Get", func(t *testing.T) {
			t.Parallel()
			e := newSessionUsecaseEnv(t)
			e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
				Return(sessionFixture(userTargetID), nil)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(tc.target(), nil)
			got, err := e.su.Get(tc.caller(e.userEnv), userTargetID, sessionTestSID)
			if !tc.visible {
				requireSessionNotFound(t, err, map[string]string{"session_id": sessionTestSID.String()})
				return
			}
			require.NoError(t, err)
			assert.Equal(t, sessionFixture(userTargetID), got)
		})
		t.Run(tc.name+"/Revoke", func(t *testing.T) {
			t.Parallel()
			e := newSessionUsecaseEnv(t)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(tc.target(), nil)
			if tc.visible {
				e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, []uuid.UUID{sessionTestSID},
					"force_logout").Return([]uuid.UUID{sessionTestSID}, nil)
				e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
					Return(sessionRevokedFixture(userTargetID), nil)
			}
			got, err := e.su.Revoke(tc.caller(e.userEnv), userTargetID, sessionTestSID)
			if !tc.visible {
				requireSessionNotFound(t, err, map[string]string{"session_id": sessionTestSID.String()})
				assert.Empty(t, e.events.events, "不可见时不吊销")
				assert.Empty(t, e.auditor.entries)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, biz.SessionRevoked, got.State)
			assert.Len(t, e.auditor.entries, 1)
		})
		t.Run(tc.name+"/List", func(t *testing.T) {
			t.Parallel()
			e := newSessionUsecaseEnv(t)
			ctx := tc.caller(e.userEnv)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(tc.target(), nil)
			if tc.visible {
				e.repo.EXPECT().ListSessions(gomock.Any(), tenantA, userTargetID, biz.SessionFilter{}, userNow,
					gomock.Any(), listing.Page{Limit: 21}).Return([]*biz.Session{sessionFixture(userTargetID)}, nil)
				e.repo.EXPECT().CountSessions(gomock.Any(), tenantA, userTargetID, biz.SessionFilter{}, userNow,
					gomock.Any()).Return(int64(1), nil)
			}
			got, err := e.su.List(ctx, userTargetID, biz.SessionFilter{}, listing.Page{Limit: 21})
			if !tc.visible {
				requireSessionNotFound(t, err, nil)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, &biz.SessionList{Sessions: []*biz.Session{sessionFixture(userTargetID)}, Total: 1}, got)
		})
	}
}

// TestSessionGet 断言 GetSession：在只读快照内读取；会话须属于资源名中的用户；用户已删除与不可见相同；
// active 但已过期的会话显示为 expired（不改仓储返回的值）。
func TestSessionGet(t *testing.T) {
	t.Parallel()
	notFound := map[string]string{"session_id": sessionTestSID.String()}

	t.Run("会话属于其他用户", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
			Return(sessionFixture(sessionOtherUser), nil)
		_, err := e.su.Get(e.admin(), userTargetID, sessionTestSID)
		requireSessionNotFound(t, err, notFound)
	})
	t.Run("用户已删除", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
			Return(sessionFixture(userTargetID), nil)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).
			Return(nil, biz.ErrUserNotFound.WithMetadata("user_id", userTargetID.String()))
		_, err := e.su.Get(e.admin(), userTargetID, sessionTestSID)
		requireSessionNotFound(t, err, notFound)
	})
	t.Run("会话不存在", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
			Return(nil, biz.ErrSessionNotFound.WithMetadata("session_id", sessionTestSID.String()))
		_, err := e.su.Get(e.admin(), userTargetID, sessionTestSID)
		requireSessionNotFound(t, err, notFound)
	})
	t.Run("读取用户失败原样返回", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
			Return(sessionFixture(userTargetID), nil)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(nil, errUserBoom)
		_, err := e.su.Get(e.admin(), userTargetID, sessionTestSID)
		require.ErrorIs(t, err, errUserBoom)
	})
	t.Run("过期但未落库显示为 expired", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		stored := sessionFixture(userTargetID)
		stored.IdleExpireAt = userNow.Add(-time.Minute)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).Return(stored, nil)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).Return(userTarget(), nil)
		got, err := e.su.Get(e.admin(), userTargetID, sessionTestSID)
		require.NoError(t, err)
		assert.Equal(t, biz.SessionExpired, got.State)
		assert.Equal(t, biz.SessionActive, stored.State, "只改展示副本")
		assert.Equal(t, 2, e.tx.snapshots, "调用方解析一次，读取一次")
		assert.Empty(t, e.tx.tenants, "只读，不开写事务")
	})
	t.Run("调用方解析失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		_, err := e.su.Get(t.Context(), userTargetID, sessionTestSID)
		assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
	})
}

// TestSessionList 断言 ListSessions：users/- 不读目标用户、按调用方数据范围透传 OrgScope；过滤与分页原样透传
// （空过滤由仓储按 ACTIVE 处理）；列表与总数读自同一快照；展示时 active 但已过期的会话显示为 expired。
func TestSessionList(t *testing.T) {
	t.Parallel()

	t.Run("全部可见用户", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		expired := sessionFixture(userTargetID)
		expired.AbsoluteExpireAt = userNow
		f := biz.SessionFilter{State: biz.SessionExpired}
		page := listing.Page{Offset: 20, Limit: 11}
		scope := biz.OrgScope{Departments: []uuid.UUID{userDeptA}}
		e.repo.EXPECT().ListSessions(gomock.Any(), tenantA, uuid.Nil, f, userNow, scope, page).
			Return([]*biz.Session{expired}, nil)
		e.repo.EXPECT().CountSessions(gomock.Any(), tenantA, uuid.Nil, f, userNow, scope).Return(int64(21), nil)
		got, err := e.su.List(e.deptAdmin(), uuid.Nil, f, page)
		require.NoError(t, err)
		assert.EqualValues(t, 21, got.Total)
		require.Len(t, got.Sessions, 1)
		assert.Equal(t, biz.SessionExpired, got.Sessions[0].State)
		assert.Equal(t, biz.SessionActive, expired.State)
		assert.Equal(t, 2, e.tx.snapshots, "调用方解析一次，列表与总数同一快照")
	})
	t.Run("默认过滤透传", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().ListSessions(gomock.Any(), tenantA, uuid.Nil, biz.SessionFilter{}, userNow,
			biz.OrgScope{All: true}, listing.Page{Limit: 21}).Return(nil, nil)
		e.repo.EXPECT().CountSessions(gomock.Any(), tenantA, uuid.Nil, biz.SessionFilter{}, userNow,
			biz.OrgScope{All: true}).Return(int64(0), nil)
		got, err := e.su.List(e.admin(), uuid.Nil, biz.SessionFilter{}, listing.Page{Limit: 21})
		require.NoError(t, err)
		assert.Empty(t, got.Sessions)
		assert.Zero(t, got.Total)
	})
	t.Run("目标用户已删除", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockNone).
			Return(nil, biz.ErrUserNotFound.WithMetadata("user_id", userTargetID.String()))
		_, err := e.su.List(e.admin(), userTargetID, biz.SessionFilter{}, listing.Page{Limit: 21})
		requireSessionNotFound(t, err, nil)
	})
	t.Run("列表失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().ListSessions(gomock.Any(), tenantA, uuid.Nil, gomock.Any(), userNow, gomock.Any(),
			gomock.Any()).Return(nil, errUserBoom)
		_, err := e.su.List(e.admin(), uuid.Nil, biz.SessionFilter{}, listing.Page{Limit: 21})
		require.ErrorIs(t, err, errUserBoom)
	})
	t.Run("计数失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.repo.EXPECT().ListSessions(gomock.Any(), tenantA, uuid.Nil, gomock.Any(), userNow, gomock.Any(),
			gomock.Any()).Return(nil, nil)
		e.repo.EXPECT().CountSessions(gomock.Any(), tenantA, uuid.Nil, gomock.Any(), userNow, gomock.Any()).
			Return(int64(0), errUserBoom)
		_, err := e.su.List(e.admin(), uuid.Nil, biz.SessionFilter{}, listing.Page{Limit: 21})
		require.ErrorIs(t, err, errUserBoom)
	})
	t.Run("调用方解析失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		_, err := e.su.List(t.Context(), uuid.Nil, biz.SessionFilter{}, listing.Page{Limit: 21})
		assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
	})
}

// TestSessionRevoke 断言 RevokeSession：一个事务内 iam_user FOR SHARE → UPDATE session（原因 force_logout，操作者为
// 调用方，发布 token.revoked）→ 读回会话；实际吊销时审计 session.revoked 恰好 1 条（前值为 active），已结束的会话
// 幂等返回当前状态且不审计、不发事件；active 但已过期（未落库）的会话照常吊销；会话不属于资源名中的用户返回
// USER_SESSION_NOT_FOUND。
func TestSessionRevoke(t *testing.T) {
	t.Parallel()
	notFound := map[string]string{"session_id": sessionTestSID.String()}

	t.Run("成功", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		after := sessionRevokedFixture(userTargetID)
		gomock.InOrder(
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil),
			e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, []uuid.UUID{sessionTestSID},
				"force_logout").DoAndReturn(
				func(ctx context.Context, _, _ uuid.UUID, ids []uuid.UUID, _ string) ([]uuid.UUID, error) {
					assert.Equal(t, "user:"+userAdminID.String(), biz.CreatedBy(ctx), "操作者为调用方")
					return ids, nil
				}),
			e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).Return(after, nil),
		)
		got, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		require.NoError(t, err)
		assert.Equal(t, after, got)
		assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants, "一个事务")
		require.Len(t, e.events.events, 1)
		assert.Equal(t, biz.TokenRevoked{
			UserID: userTargetID, SessionIDs: []uuid.UUID{sessionTestSID}, Reason: biz.RevokeForceLogout,
		}, e.events.events[0].Payload)
		require.Len(t, e.auditor.entries, 1)
		a := e.auditor.entries[0]
		assert.Equal(t, "session.revoked", a.Entity+"."+a.Action)
		assert.Equal(t, tenantA, a.TenantID)
		assert.Equal(t, after.ResourceName(), a.ResourceName)
		assert.Nil(t, a.Actor, "操作者取 context 中的调用方")
		assert.Same(t, after, a.New)
		assert.Equal(t, sessionFixture(userTargetID), a.Old, "前值为吊销前的 active 会话")
	})
	t.Run("已结束幂等", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		ended := sessionFixture(userTargetID)
		ended.State = biz.SessionExpired
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
		e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, []uuid.UUID{sessionTestSID},
			"force_logout").Return(nil, nil)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).Return(ended, nil)
		got, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		require.NoError(t, err)
		assert.Equal(t, biz.SessionExpired, got.State, "返回当前状态")
		assert.Empty(t, e.auditor.entries, "幂等无审计")
		assert.Empty(t, e.events.events)
	})
	t.Run("已过期但未落库仍被吊销", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		// 吊销语句只看 state = 'active'：空闲已过期但清理任务尚未落库的会话照常吊销（拦住剩余的访问令牌）。
		after := sessionRevokedFixture(userTargetID)
		after.IdleExpireAt = userNow.Add(-time.Second)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
		e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, []uuid.UUID{sessionTestSID},
			"force_logout").Return([]uuid.UUID{sessionTestSID}, nil)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).Return(after, nil)
		got, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		require.NoError(t, err)
		assert.Equal(t, biz.SessionRevoked, got.State, "吊销优先于过期展示")
		assert.Equal(t, "force_logout", got.RevokeReason)
		require.Len(t, e.events.events, 1, "发布 token.revoked")
		require.Len(t, e.auditor.entries, 1, "实际吊销，审计 1 条")
		assert.Equal(t, "session.revoked", e.auditor.entries[0].Entity+"."+e.auditor.entries[0].Action)
	})
	t.Run("会话属于其他用户", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
		e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), "force_logout").
			Return(nil, nil)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
			Return(sessionFixture(sessionOtherUser), nil)
		_, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		requireSessionNotFound(t, err, notFound)
		assert.Empty(t, e.auditor.entries)
	})
	t.Run("会话不存在", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
		e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), "force_logout").
			Return(nil, nil)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).Return(nil, biz.ErrSessionNotFound.
			WithMetadata("session_id", sessionTestSID.String()))
		_, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		requireSessionNotFound(t, err, notFound)
	})
	t.Run("用户已删除", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).
			Return(nil, biz.ErrUserNotFound.WithMetadata("user_id", userTargetID.String()))
		_, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		requireSessionNotFound(t, err, notFound)
	})
	t.Run("吊销失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
		e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), "force_logout").
			Return(nil, errUserBoom)
		_, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		require.ErrorIs(t, err, errUserBoom)
	})
	t.Run("审计失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		e.auditor.err = errUserBoom
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, userTargetID, biz.LockShare).Return(userTarget(), nil)
		e.sessions.EXPECT().RevokeSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), "force_logout").
			Return([]uuid.UUID{sessionTestSID}, nil)
		e.repo.EXPECT().GetSession(gomock.Any(), tenantA, sessionTestSID, biz.LockNone).
			Return(sessionRevokedFixture(userTargetID), nil)
		_, err := e.su.Revoke(e.admin(), userTargetID, sessionTestSID)
		require.ErrorIs(t, err, errUserBoom)
	})
	t.Run("调用方解析失败", func(t *testing.T) {
		t.Parallel()
		e := newSessionUsecaseEnv(t)
		_, err := e.su.Revoke(t.Context(), userTargetID, sessionTestSID)
		assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
	})
}
