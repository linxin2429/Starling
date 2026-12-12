package service

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

var (
	sessionSvcTenant = uuid.MustParse("01900000-0000-7000-8000-0000000000c1")
	sessionSvcAdmin  = uuid.MustParse("01900000-0000-7000-8000-0000000000c2")
	sessionSvcUser   = uuid.MustParse("01900000-0000-7000-8000-0000000000c3")
	sessionSvcID     = uuid.MustParse("01900000-0000-7000-8000-0000000000c4")
	sessionSvcNow    = time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)
)

// TestSessionRequestsValidate 断言 SessionService 请求的 protovalidate 规则：资源名与 parent 的格式。
func TestSessionRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "users/" + sessionSvcUser.String() + "/sessions/" + sessionSvcID.String()
	require.NoError(t, v.Validate(&iamv1.GetSessionRequest{Name: name}))
	require.Error(t, v.Validate(&iamv1.GetSessionRequest{Name: "users/x/sessions/y"}))
	require.NoError(t, v.Validate(&iamv1.RevokeSessionRequest{Name: name}))
	require.NoError(t, v.Validate(&iamv1.ListSessionsRequest{Parent: "users/-"}))
	require.NoError(t, v.Validate(&iamv1.ListSessionsRequest{Parent: "users/" + sessionSvcUser.String()}))
	require.Error(t, v.Validate(&iamv1.ListSessionsRequest{Parent: "users/*"}))
	require.Error(t, v.Validate(&iamv1.ListSessionsRequest{Parent: "users/-", PageSize: -1}))
}

// TestParseSessionParent 断言 parent 解析：users/- 为全部用户（uuid.Nil），其他非法值为 INVALID_ARGUMENT（field.parent）。
func TestParseSessionParent(t *testing.T) {
	t.Parallel()
	id, err := parseSessionParent("users/-")
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, id)
	id, err = parseSessionParent("users/" + sessionSvcUser.String())
	require.NoError(t, err)
	assert.Equal(t, sessionSvcUser, id)
	for _, bad := range []string{"", "users/", "users/x", "tenants/-", "users/--", "users/" + sessionSvcUser.String() + "/"} {
		_, err := parseSessionParent(bad)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), bad)
		assert.Contains(t, errorx.From(err).Metadata(), "field.parent", bad)
	}
}

// TestParseSessionFilter 断言过滤取值：枚举名与短名两种写法（带或不带引号）、空串为默认的 ACTIVE；其他字段、运算符、
// 取值与多个条件都是 INVALID_ARGUMENT（field.filter）。
func TestParseSessionFilter(t *testing.T) {
	t.Parallel()
	ok := map[string]biz.SessionState{
		"":                        biz.SessionActive,
		"  ":                      biz.SessionActive,
		"state = STATE_ACTIVE":    biz.SessionActive,
		`state = "ACTIVE"`:        biz.SessionActive,
		"state=REVOKED":           biz.SessionRevoked,
		`state = "STATE_REVOKED"`: biz.SessionRevoked,
		"state = STATE_EXPIRED":   biz.SessionExpired,
		`state = "EXPIRED"`:       biz.SessionExpired,
	}
	for in, want := range ok {
		got, err := parseSessionFilter(in)
		require.NoError(t, err, in)
		assert.Equal(t, biz.SessionFilter{State: want}, got, in)
	}
	for _, bad := range []string{
		"state != ACTIVE", "state > ACTIVE", "state = active", "state = BOGUS", "state = STATE_UNSPECIFIED",
		"user = x", "state = ACTIVE AND state = REVOKED", `state = "ACTIVE*"`, "state = ACTIVE OR state = REVOKED",
		"(state = ACTIVE)",
	} {
		_, err := parseSessionFilter(bad)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), bad)
		assert.Contains(t, errorx.From(err).Metadata(), "field.filter", bad)
	}
}

// sessionSvcEnv 是 SessionService 的测试环境：真实的 SessionUsecase，仓储为 mock，事务直接执行。
type sessionSvcEnv struct {
	sessions *mock.MockSessionRepo
	users    *mock.MockUserRepo
	revoker  *mock.MockSessionRevokeRepo
	svc      *SessionService
}

func newSessionSvcEnv(t *testing.T) *sessionSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &sessionSvcEnv{
		sessions: mock.NewMockSessionRepo(ctrl), users: mock.NewMockUserRepo(ctrl),
		revoker: mock.NewMockSessionRevokeRepo(ctrl),
	}
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	tx := snapshotTx{}
	uc := biz.NewSessionUsecase(biz.SessionDeps{
		Tx: tx, Callers: biz.NewCallerResolver(tx, mock.NewMockRoleRepo(ctrl), mock.NewMockDepartmentRepo(ctrl)),
		Grants: biz.NewGrantChecker(nil), Users: e.users, Sessions: e.sessions,
		Versions: biz.NewVersions(mock.NewMockVersionRepo(ctrl), e.revoker, mock.NewMockAppOwnerRepo(ctrl),
			mock.NewMockEventPublisher(ctrl), nil),
		Auditor: mock.NewMockAuditor(ctrl), Clock: clock.NewFake(sessionSvcNow),
	})
	e.svc = NewSessionService(uc, pager)
	return e
}

// sessionSvcCtx 返回 ALL 数据范围的管理员主体（不带角色，调用方解析不读库）。
func sessionSvcCtx(t *testing.T) context.Context {
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: sessionSvcAdmin.String(), TenantID: sessionSvcTenant.String(),
		DataScope: principal.ScopeAll,
	})
}

// sessionSvcSession 返回 sessionSvcUser 的会话。
func sessionSvcSession(id uuid.UUID, state biz.SessionState) *biz.Session {
	return &biz.Session{
		ID: id, TenantID: sessionSvcTenant, UserID: sessionSvcUser, State: state, AuthMethods: []string{"pwd"},
		IdleExpireAt: sessionSvcNow.Add(time.Hour), AbsoluteExpireAt: sessionSvcNow.Add(2 * time.Hour),
		CreatedAt: sessionSvcNow.Add(-time.Hour), RefreshedAt: sessionSvcNow.Add(-time.Hour),
	}
}

// TestSessionServiceErrors 断言错误透传与在 biz 之前完成的解析：没有主体 UNAUTHENTICATED、会话资源名非法按会话
// 不存在、parent 与过滤非法 INVALID_ARGUMENT。
func TestSessionServiceErrors(t *testing.T) {
	t.Parallel()
	e := newSessionSvcEnv(t)
	anon := t.Context()
	name := "users/" + sessionSvcUser.String() + "/sessions/" + sessionSvcID.String()
	unauth := errorx.ReasonUnauthenticated
	notFound := errorx.ReasonOf(biz.ErrSessionNotFound)

	_, err := e.svc.GetSession(anon, &iamv1.GetSessionRequest{Name: name})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = e.svc.RevokeSession(anon, &iamv1.RevokeSessionRequest{Name: name})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = e.svc.ListSessions(anon, &iamv1.ListSessionsRequest{Parent: "users/-"})
	assert.Equal(t, unauth, errorx.ReasonOf(err))

	ctx := sessionSvcCtx(t)
	_, err = e.svc.GetSession(ctx, &iamv1.GetSessionRequest{Name: "users/x/sessions/y"})
	assert.Equal(t, notFound, errorx.ReasonOf(err))
	_, err = e.svc.RevokeSession(ctx, &iamv1.RevokeSessionRequest{Name: "users/" + sessionSvcUser.String()})
	assert.Equal(t, notFound, errorx.ReasonOf(err))
	_, err = e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: "users/x"})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	_, err = e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: "users/-", Filter: "state = BOGUS"})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	_, err = e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: "users/-", PageToken: "garbage"})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))

	// biz 错误原样返回。
	e.sessions.EXPECT().ListSessions(gomock.Any(), sessionSvcTenant, uuid.Nil, gomock.Any(), sessionSvcNow,
		gomock.Any(), gomock.Any()).Return(nil, errorx.Internal(errorx.ReasonInternal, "boom"))
	_, err = e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: "users/-"})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
}

// TestSessionServiceGetRevoke 断言 GetSession 与 RevokeSession 的请求与响应转换：资源名解析为用户与会话 ID，
// 响应为 API 表示；已结束的会话吊销幂等返回当前状态。
func TestSessionServiceGetRevoke(t *testing.T) {
	t.Parallel()
	e := newSessionSvcEnv(t)
	ctx := sessionSvcCtx(t)
	name := "users/" + sessionSvcUser.String() + "/sessions/" + sessionSvcID.String()
	user := &biz.User{ID: sessionSvcUser, TenantID: sessionSvcTenant, State: biz.UserActive}

	e.sessions.EXPECT().GetSession(gomock.Any(), sessionSvcTenant, sessionSvcID, biz.LockNone).
		Return(sessionSvcSession(sessionSvcID, biz.SessionActive), nil)
	e.users.EXPECT().GetUser(gomock.Any(), sessionSvcTenant, sessionSvcUser, biz.LockNone).Return(user, nil)
	got, err := e.svc.GetSession(ctx, &iamv1.GetSessionRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, name, got.GetName())
	assert.Equal(t, iamv1.Session_STATE_ACTIVE, got.GetState())

	e.users.EXPECT().GetUser(gomock.Any(), sessionSvcTenant, sessionSvcUser, biz.LockShare).Return(user, nil)
	e.revoker.EXPECT().RevokeSessions(gomock.Any(), sessionSvcTenant, sessionSvcUser, []uuid.UUID{sessionSvcID},
		"force_logout").Return(nil, nil)
	e.sessions.EXPECT().GetSession(gomock.Any(), sessionSvcTenant, sessionSvcID, biz.LockNone).
		Return(sessionSvcSession(sessionSvcID, biz.SessionExpired), nil)
	got, err = e.svc.RevokeSession(ctx, &iamv1.RevokeSessionRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, name, got.GetName())
	assert.Equal(t, iamv1.Session_STATE_EXPIRED, got.GetState())

	e.users.EXPECT().GetUser(gomock.Any(), sessionSvcTenant, sessionSvcUser, biz.LockShare).
		Return(nil, biz.ErrUserNotFound)
	_, err = e.svc.RevokeSession(ctx, &iamv1.RevokeSessionRequest{Name: name})
	assert.Equal(t, errorx.ReasonOf(biz.ErrSessionNotFound), errorx.ReasonOf(err))
}

// TestSessionServiceList 断言 ListSessions：过滤规范化后传给 biz、分页多取一条并返回下一页令牌与总数；下一页令牌绑定
// 租户、parent 与规范化后的状态——同一状态的两种写法共用令牌，parent 或状态变化后令牌失效。
func TestSessionServiceList(t *testing.T) {
	t.Parallel()
	e := newSessionSvcEnv(t)
	ctx := sessionSvcCtx(t)
	active := biz.SessionFilter{State: biz.SessionActive}
	all := biz.OrgScope{All: true}
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	rows := make([]*biz.Session, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, sessionSvcSession(id, biz.SessionActive))
	}

	e.sessions.EXPECT().ListSessions(gomock.Any(), sessionSvcTenant, uuid.Nil, active, sessionSvcNow, all,
		listing.Page{Offset: 0, Limit: 3}).Return(rows, nil)
	e.sessions.EXPECT().CountSessions(gomock.Any(), sessionSvcTenant, uuid.Nil, active, sessionSvcNow, all).
		Return(int64(5), nil)
	resp, err := e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: "users/-", PageSize: 2})
	require.NoError(t, err)
	require.Len(t, resp.GetSessions(), 2)
	assert.Equal(t, "users/"+sessionSvcUser.String()+"/sessions/"+ids[0].String(), resp.GetSessions()[0].GetName())
	assert.EqualValues(t, 5, resp.GetTotalSize())
	next := resp.GetNextPageToken()
	require.NotEmpty(t, next)

	// 同一状态的另一种写法沿用令牌。
	e.sessions.EXPECT().ListSessions(gomock.Any(), sessionSvcTenant, uuid.Nil, active, sessionSvcNow, all,
		listing.Page{Offset: 2, Limit: 3}).Return(rows[2:], nil)
	e.sessions.EXPECT().CountSessions(gomock.Any(), sessionSvcTenant, uuid.Nil, active, sessionSvcNow, all).
		Return(int64(5), nil)
	resp, err = e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{
		Parent: "users/-", PageSize: 2, PageToken: next, Filter: `state = "STATE_ACTIVE"`,
	})
	require.NoError(t, err)
	require.Len(t, resp.GetSessions(), 1)
	assert.Empty(t, resp.GetNextPageToken())

	// parent 或状态变化后令牌失效（在 biz 之前拒绝）。
	for _, req := range []*iamv1.ListSessionsRequest{
		{Parent: "users/" + sessionSvcUser.String(), PageSize: 2, PageToken: next},
		{Parent: "users/-", PageSize: 2, PageToken: next, Filter: "state = REVOKED"},
	} {
		_, err := e.svc.ListSessions(ctx, req)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), req.String())
	}

	// 具体用户的列表与 REVOKED 过滤。
	revoked := biz.SessionFilter{State: biz.SessionRevoked}
	e.users.EXPECT().GetUser(gomock.Any(), sessionSvcTenant, sessionSvcUser, biz.LockNone).
		Return(&biz.User{ID: sessionSvcUser, TenantID: sessionSvcTenant}, nil)
	e.sessions.EXPECT().ListSessions(gomock.Any(), sessionSvcTenant, sessionSvcUser, revoked, sessionSvcNow, all,
		gomock.Any()).Return(nil, nil)
	e.sessions.EXPECT().CountSessions(gomock.Any(), sessionSvcTenant, sessionSvcUser, revoked, sessionSvcNow, all).
		Return(int64(0), nil)
	resp, err = e.svc.ListSessions(ctx, &iamv1.ListSessionsRequest{
		Parent: "users/" + sessionSvcUser.String(), Filter: "state = REVOKED",
	})
	require.NoError(t, err)
	assert.Empty(t, resp.GetSessions())
	assert.Zero(t, resp.GetTotalSize())
}
