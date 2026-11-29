//go:build integration

package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// sessionITName 返回会话资源名。
func sessionITName(uid, sid uuid.UUID) string {
	return "users/" + uid.String() + "/sessions/" + sid.String()
}

// sessionITUser 返回租户 tenant 中的用户主体令牌（apigw 签发，ID 随机）；mutate 补充角色、数据范围与 padm 等字段。
func sessionITUser(t *testing.T, e *testEnv, tenant uuid.UUID, mutate func(p *principal.Principal)) context.Context {
	t.Helper()
	p := &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(), DataScope: principal.ScopeAll,
	}
	if mutate != nil {
		mutate(p)
	}
	return withToken(e.apigw.token(t, p))
}

// sessionITResult 是 sessionITCall 的结果：各方法的错误与两种列表的会话资源名。
type sessionITResult struct {
	errs     map[string]error
	listAll  []string
	listUser []string
}

// sessionITCall 以 ctx 调用 SessionService：Get(get)、Revoke(revoke)、List(users/-) 与 List(parent)。
func sessionITCall(ctx context.Context, c iamv1.SessionServiceClient, get, revoke, parent string) sessionITResult {
	out := sessionITResult{errs: map[string]error{}}
	_, out.errs["GetSession"] = c.GetSession(ctx, &iamv1.GetSessionRequest{Name: get})
	_, out.errs["RevokeSession"] = c.RevokeSession(ctx, &iamv1.RevokeSessionRequest{Name: revoke})
	all, err := c.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: "users/-", PageSize: 500})
	out.errs["ListSessions(users/-)"] = err
	for _, s := range all.GetSessions() {
		out.listAll = append(out.listAll, s.GetName())
	}
	user, err := c.ListSessions(ctx, &iamv1.ListSessionsRequest{Parent: parent, PageSize: 500})
	out.errs["ListSessions(user)"] = err
	for _, s := range user.GetSessions() {
		out.listUser = append(out.listUser, s.GetName())
	}
	return out
}

// sessionITNames 返回列表响应中的会话资源名。
func sessionITNames(resp *iamv1.ListSessionsResponse) []string {
	out := make([]string, 0, len(resp.GetSessions()))
	for _, s := range resp.GetSessions() {
		out = append(out, s.GetName())
	}
	return out
}

// sessionITCount 返回租户 tenant 中满足 where 的会话数。
func sessionITCount(t *testing.T, e *testEnv, tenant uuid.UUID, where string, args ...any) int64 {
	t.Helper()
	var n int64
	err := e.db.App.InTx(db.WithTenant(context.Background(), tenant.String()), func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Raw("SELECT count(*) FROM session WHERE tenant_id = ? AND "+where,
			append([]any{tenant}, args...)...).Scan(&n).Error
	})
	require.NoError(t, err)
	return n
}

// TestSessionServiceAuthz 覆盖第 9.6 节的主体矩阵：tenant_admin、tenant_security_admin 与 padm 代租户全部成功；
// tenant_viewer、APP、SERVICE 为 PERMISSION_DENIED；无令牌为 UNAUTHENTICATED；部门范围受限的管理员对本部门用户成功、
// 对部门外用户 USER_SESSION_NOT_FOUND，users/- 只列出可见用户的会话；其他租户的管理员（BOLA）一律
// USER_SESSION_NOT_FOUND 且列表中看不到本租户的会话。
func TestSessionServiceAuthz(t *testing.T) {
	e := authITServer(t, nil)
	newTenantITEnv(t, e) // 创建平台租户（padm 代租户）
	f := newAuthITFixture(t, e, "", nil)
	f.users.templateRole(t, "tenant_admin")
	f.users.templateRole(t, "tenant_security_admin")
	f.users.templateRole(t, "tenant_viewer")
	f.users.role(t, "session_scoped", "iam:session:*")
	deptA, deptB := f.users.department(t, "研发部"), f.users.department(t, "市场部")
	inA := f.user(t, "sess-a", func(u *biz.User) { u.DepartmentID = deptA })
	inB := f.user(t, "sess-b", func(u *biz.User) { u.DepartmentID = deptB })
	loginAs := func(username string) uuid.UUID {
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), username, authITPassword)
		require.NoError(t, err)
		return authITSessionID(t, tokens)
	}
	nameA, revokeA := sessionITName(inA, loginAs("sess-a")), sessionITName(inA, loginAs("sess-a"))
	nameB := sessionITName(inB, loginAs("sess-b"))
	client := iamv1.NewSessionServiceClient(e.conn)

	other := newAuthITFixture(t, e, "", nil)
	other.users.templateRole(t, "tenant_admin")

	allowed := []struct {
		name string
		ctx  context.Context
	}{
		{"tenant_admin", sessionITUser(t, e, f.tenant, func(p *principal.Principal) {
			p.Roles = []string{"tenant_admin"}
		})},
		{"tenant_security_admin", sessionITUser(t, e, f.tenant, func(p *principal.Principal) {
			p.Roles = []string{"tenant_security_admin"}
		})},
		{"padm 代租户", sessionITUser(t, e, f.tenant, func(p *principal.Principal) {
			p.HomeTenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
		})},
	}
	for _, c := range allowed {
		t.Run(c.name, func(t *testing.T) {
			r := sessionITCall(c.ctx, client, nameA, revokeA, "users/"+inB.String())
			for method, err := range r.errs {
				require.NoError(t, err, method)
			}
			assert.Subset(t, r.listAll, []string{nameA, nameB})
			assert.Equal(t, []string{nameB}, r.listUser)
		})
	}

	t.Run("部门范围受限的管理员", func(t *testing.T) {
		ctx := sessionITUser(t, e, f.tenant, func(p *principal.Principal) {
			p.Roles, p.DataScope, p.OrgIDs = []string{"session_scoped"}, principal.ScopeOrg, []string{deptA.String()}
		})
		r := sessionITCall(ctx, client, nameA, revokeA, "users/"+inA.String())
		for method, err := range r.errs {
			require.NoError(t, err, method)
		}
		assert.Equal(t, []string{nameA}, r.listUser)
		require.NotEmpty(t, r.listAll)
		for _, n := range r.listAll {
			assert.True(t, strings.HasPrefix(n, "users/"+inA.String()+"/"), "users/- 只列出可见用户的会话：%s", n)
		}

		r = sessionITCall(ctx, client, nameB, nameB, "users/"+inB.String())
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(r.errs["GetSession"]).Reason())
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(r.errs["RevokeSession"]).Reason())
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(r.errs["ListSessions(user)"]).Reason())
		assert.Equal(t, biz.SessionActive, f.session(t, authITSessionIDOf(t, nameB)).State, "部门外的会话未被吊销")
	})

	t.Run("其他租户的管理员（BOLA）", func(t *testing.T) {
		ctx := sessionITUser(t, e, other.tenant, func(p *principal.Principal) { p.Roles = []string{"tenant_admin"} })
		r := sessionITCall(ctx, client, nameB, nameB, "users/"+inB.String())
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(r.errs["GetSession"]).Reason())
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(r.errs["RevokeSession"]).Reason())
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(r.errs["ListSessions(user)"]).Reason())
		require.NoError(t, r.errs["ListSessions(users/-)"])
		assert.Empty(t, r.listAll)
		assert.Equal(t, biz.SessionActive, f.session(t, authITSessionIDOf(t, nameB)).State)
	})

	denied := []struct {
		name string
		ctx  context.Context
		code errorx.Code
	}{
		{"tenant_viewer", sessionITUser(t, e, f.tenant, func(p *principal.Principal) {
			p.Roles = []string{"tenant_viewer"}
		}), errorx.CodePermissionDenied},
		{"APP 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeApp, ID: uuid.NewString(), TenantID: f.tenant.String(),
		})), errorx.CodePermissionDenied},
		{"SERVICE 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "apigw",
		})), errorx.CodePermissionDenied},
		{"无令牌", context.Background(), errorx.CodeUnauthenticated},
	}
	for _, c := range denied {
		r := sessionITCall(c.ctx, client, nameB, nameB, "users/"+inB.String())
		for method, err := range r.errs {
			assert.Equal(t, c.code, userITCode(err), c.name+" "+method)
		}
	}
	assert.Equal(t, biz.SessionActive, f.session(t, authITSessionIDOf(t, nameB)).State)
}

// authITSessionIDOf 返回会话资源名中的会话 ID。
func authITSessionIDOf(t *testing.T, name string) uuid.UUID {
	t.Helper()
	return uuid.MustParse(name[strings.LastIndexByte(name, '/')+1:])
}

// TestSessionServiceIntegration 覆盖第 9.6 节的功能：强制下线（审计、token.revoked、刷新失效）与幂等；List 默认只返回
// ACTIVE，REVOKED / EXPIRED 两种写法；过期但未落库的会话显示为 EXPIRED、吊销时照常吊销；分页与 total；资源名中的
// 用户与会话不匹配。
func TestSessionServiceIntegration(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", nil)
	f.users.templateRole(t, "tenant_admin")
	adminID := uuid.New()
	// adminCtx 在各子测试内部创建管理员 context（子测试闭包不捕获外层 context）。
	adminCtx := func(t *testing.T) context.Context {
		return sessionITUser(t, e, f.tenant, func(p *principal.Principal) {
			p.ID, p.Roles = adminID.String(), []string{"tenant_admin"}
		})
	}
	client := iamv1.NewSessionServiceClient(e.conn)

	uid := f.user(t, "sess-func", nil)
	tokens := make([]*iamv1.AuthTokens, 0, 3)
	for range 3 {
		tok, err := f.login(authITCtx(t, e, authITNewIP()), "sess-func", authITPassword)
		require.NoError(t, err)
		tokens = append(tokens, tok)
	}
	s1, s2, s3 := authITSessionID(t, tokens[0]), authITSessionID(t, tokens[1]), authITSessionID(t, tokens[2])
	f.exec(t, "UPDATE session SET idle_expire_at = now() - interval '1 minute' WHERE id = ?", s3)
	parent := "users/" + uid.String()

	t.Run("强制下线", func(t *testing.T) {
		admin := adminCtx(t)
		audits := authITOutboxCount(t, e, f.tenant, "audit.")
		revoked := authITOutboxCount(t, e, f.tenant, "dom.iam.token.revoked")
		got, err := client.RevokeSession(admin, &iamv1.RevokeSessionRequest{Name: sessionITName(uid, s2)})
		require.NoError(t, err)
		assert.Equal(t, iamv1.Session_STATE_REVOKED, got.GetState())
		assert.Equal(t, iamv1.Session_REVOKE_REASON_FORCE_LOGOUT, got.GetRevokeReason())
		assert.NotNil(t, got.GetRevokeTime())
		assert.Equal(t, audits+1, authITOutboxCount(t, e, f.tenant, "audit."), "恰好一条审计")
		assert.Equal(t, 1, authITOutboxCount(t, e, f.tenant, "audit.iam.session.revoked"))
		assert.Equal(t, revoked+1, authITOutboxCount(t, e, f.tenant, "dom.iam.token.revoked"))
		stored := f.session(t, s2)
		assert.Equal(t, biz.SessionRevoked, stored.State)
		assert.Equal(t, "force_logout", stored.RevokeReason)
		assert.Equal(t, "user:"+adminID.String(), stored.UpdatedBy)

		_, err = f.refresh(authITCtx(t, e, authITNewIP()), tokens[1].GetRefreshToken())
		assert.Equal(t, "REFRESH_TOKEN_INVALID", authITErr(err).Reason(), "被吊销的会话不能刷新")

		// 已结束的会话幂等返回当前状态，无审计、无事件。
		again, err := client.RevokeSession(admin, &iamv1.RevokeSessionRequest{Name: sessionITName(uid, s2)})
		require.NoError(t, err)
		assert.Equal(t, iamv1.Session_STATE_REVOKED, again.GetState())
		assert.Equal(t, audits+1, authITOutboxCount(t, e, f.tenant, "audit."))
		assert.Equal(t, revoked+1, authITOutboxCount(t, e, f.tenant, "dom.iam.token.revoked"))
	})

	t.Run("状态过滤", func(t *testing.T) {
		admin := adminCtx(t)
		cases := []struct {
			filter string
			want   []string
		}{
			{"", []string{sessionITName(uid, s1)}},
			{`state = "REVOKED"`, []string{sessionITName(uid, s2)}},
			{"state = STATE_REVOKED", []string{sessionITName(uid, s2)}},
			{"state = STATE_EXPIRED", []string{sessionITName(uid, s3)}},
			{`state = "ACTIVE"`, []string{sessionITName(uid, s1)}},
		}
		for _, c := range cases {
			resp, err := client.ListSessions(admin, &iamv1.ListSessionsRequest{Parent: parent, Filter: c.filter})
			require.NoError(t, err, c.filter)
			assert.Equal(t, c.want, sessionITNames(resp), c.filter)
			assert.EqualValues(t, len(c.want), resp.GetTotalSize(), c.filter)
		}
		resp, err := client.ListSessions(admin, &iamv1.ListSessionsRequest{Parent: parent, Filter: "state = EXPIRED"})
		require.NoError(t, err)
		require.Len(t, resp.GetSessions(), 1)
		assert.Equal(t, iamv1.Session_STATE_EXPIRED, resp.GetSessions()[0].GetState(), "过期但未落库显示为 EXPIRED")
		_, err = client.ListSessions(admin, &iamv1.ListSessionsRequest{Parent: parent, Filter: "state = BOGUS"})
		assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err))
	})

	t.Run("读取", func(t *testing.T) {
		admin := adminCtx(t)
		got, err := client.GetSession(admin, &iamv1.GetSessionRequest{Name: sessionITName(uid, s3)})
		require.NoError(t, err)
		assert.Equal(t, iamv1.Session_STATE_EXPIRED, got.GetState())
		assert.Equal(t, biz.SessionActive, f.session(t, s3).State, "只改展示，不写库")
		got, err = client.GetSession(admin, &iamv1.GetSessionRequest{Name: sessionITName(uid, s1)})
		require.NoError(t, err)
		assert.Equal(t, iamv1.Session_STATE_ACTIVE, got.GetState())
		assert.Equal(t, []string{"pwd"}, got.GetAuthMethods())
		assert.Equal(t, authITUserAgent, got.GetUserAgent())
		assert.NotEmpty(t, got.GetClientIp())

		_, err = client.GetSession(admin, &iamv1.GetSessionRequest{Name: sessionITName(uuid.New(), s1)})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason(), "会话不属于资源名中的用户")
		assert.Equal(t, map[string]string{"session_id": s1.String()}, authITErr(err).Metadata())
		_, err = client.RevokeSession(admin, &iamv1.RevokeSessionRequest{Name: sessionITName(uuid.New(), s1)})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason())
		assert.Equal(t, biz.SessionActive, f.session(t, s1).State)
		_, err = client.GetSession(admin, &iamv1.GetSessionRequest{Name: sessionITName(uid, uuid.New())})
		assert.Equal(t, "USER_SESSION_NOT_FOUND", authITErr(err).Reason())
	})

	t.Run("分页", func(t *testing.T) {
		admin := adminCtx(t)
		pid := f.user(t, "sess-page", nil)
		names := make([]string, 0, 3)
		for range 3 {
			tok, err := f.login(authITCtx(t, e, authITNewIP()), "sess-page", authITPassword)
			require.NoError(t, err)
			names = append([]string{tok.GetSession()}, names...) // created_at 降序
		}
		p := "users/" + pid.String()
		first, err := client.ListSessions(admin, &iamv1.ListSessionsRequest{Parent: p, PageSize: 2})
		require.NoError(t, err)
		assert.Equal(t, names[:2], sessionITNames(first))
		assert.EqualValues(t, 3, first.GetTotalSize())
		require.NotEmpty(t, first.GetNextPageToken())
		second, err := client.ListSessions(admin, &iamv1.ListSessionsRequest{
			Parent: p, PageSize: 2, PageToken: first.GetNextPageToken(), Filter: "state = STATE_ACTIVE",
		})
		require.NoError(t, err)
		assert.Equal(t, names[2:], sessionITNames(second))
		assert.Empty(t, second.GetNextPageToken())
		_, err = client.ListSessions(admin, &iamv1.ListSessionsRequest{
			Parent: "users/-", PageSize: 2, PageToken: first.GetNextPageToken(),
		})
		assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err), "parent 变化后令牌失效")
	})

	// 放在最后：会改变 s3 的库中状态，前面的子测试依赖它是「active 但已过期」。
	t.Run("吊销已过期但未落库的会话", func(t *testing.T) {
		admin := adminCtx(t)
		audits := authITOutboxCount(t, e, f.tenant, "audit.iam.session.revoked")
		revoked := authITOutboxCount(t, e, f.tenant, "dom.iam.token.revoked")
		got, err := client.RevokeSession(admin, &iamv1.RevokeSessionRequest{Name: sessionITName(uid, s3)})
		require.NoError(t, err)
		assert.Equal(t, iamv1.Session_STATE_REVOKED, got.GetState(), "吊销语句只看 state = 'active'，照常吊销")
		assert.Equal(t, iamv1.Session_REVOKE_REASON_FORCE_LOGOUT, got.GetRevokeReason())
		assert.Equal(t, audits+1, authITOutboxCount(t, e, f.tenant, "audit.iam.session.revoked"))
		assert.Equal(t, revoked+1, authITOutboxCount(t, e, f.tenant, "dom.iam.token.revoked"))
		stored := f.session(t, s3)
		assert.Equal(t, biz.SessionRevoked, stored.State)
		assert.Equal(t, "force_logout", stored.RevokeReason)
	})
}

// TestSessionCleanupComponent 覆盖第 9.7 节：清理组件（leader cleanup.iam，间隔 200ms、保留 24 小时）把停用租户中建立于
// 停用之前的 6000 个有效会话分两批置为 revoked(tenant_disabled) 且不发 token.revoked，把已过期的有效会话落为 expired，
// 删除结束超过 24 小时的会话（未到保留期的保留），操作者为 system:iam，并计 iot_iam_sessions_revoked_total。
func TestSessionCleanupComponent(t *testing.T) {
	e := authITServer(t, func(c *conf.Config) {
		c.Session.CleanupInterval = 200 * time.Millisecond
		c.Session.RetentionAfterEnd = 24 * time.Hour
	})
	disabled := newAuthITFixture(t, e, "", nil)
	active := newAuthITFixture(t, e, "", nil)
	uid := uuid.New()
	const insert = `INSERT INTO session (id, tenant_id, user_id, state, refresh_salt, refreshed_at, idle_expire_at,
  absolute_expire_at, revoked_at, revoke_reason, created_at, updated_at, created_by, updated_by)
SELECT gen_random_uuid(), ?, ?, ?, decode(repeat('ab', 32), 'hex'), now() - interval '1 hour', ?::timestamptz,
  now() + interval '7 days', ?::timestamptz, ?, now() - interval '1 hour', now() - interval '1 hour', 'system:test',
  'system:test'
FROM generate_series(1, ?)`
	now := time.Now().UTC()
	// ① 停用租户中建立于停用之前的有效会话。
	disabled.exec(t, insert, disabled.tenant, uid, "active", now.Add(time.Hour), nil, nil, 6000)
	revokedBefore := authITOutboxCount(t, e, disabled.tenant, "dom.iam.token.revoked")
	disabled.exec(t, "UPDATE tenant SET state = 'disabled', disabled_at = now(), sessions_not_before = now() WHERE id = ?",
		disabled.tenant)
	// ② 已过期的有效会话；③ 结束超过 24 小时的会话（吊销与过期各一）；对照：结束 1 小时的会话保留。
	active.exec(t, insert, active.tenant, uid, "active", now.Add(-time.Minute), nil, nil, 2)
	active.exec(t, insert, active.tenant, uid, "revoked", now.Add(time.Hour), now.Add(-25*time.Hour), "logout", 1)
	active.exec(t, insert, active.tenant, uid, "expired", now.Add(-25*time.Hour), nil, nil, 1)
	active.exec(t, insert, active.tenant, uid, "revoked", now.Add(time.Hour), now.Add(-time.Hour), "logout", 1)

	require.Eventually(t, func() bool {
		return sessionITCount(t, e, disabled.tenant, "state = 'revoked' AND revoke_reason = 'tenant_disabled'") == 6000 &&
			sessionITCount(t, e, active.tenant, "state = 'active'") == 0 &&
			sessionITCount(t, e, active.tenant, "true") == 3
	}, 30*time.Second, 100*time.Millisecond, "清理未完成")

	assert.EqualValues(t, 6000, sessionITCount(t, e, disabled.tenant,
		"updated_by = 'system:iam' AND revision = 2 AND revoked_at IS NOT NULL"))
	assert.EqualValues(t, 2, sessionITCount(t, e, active.tenant, "state = 'expired' AND updated_by = 'system:iam'"),
		"过期会话落库")
	assert.EqualValues(t, 1, sessionITCount(t, e, active.tenant, "state = 'revoked' AND revoked_at > now() - interval '2 hours'"),
		"未到保留期的会话保留")
	assert.Equal(t, revokedBefore, authITOutboxCount(t, e, disabled.tenant, "dom.iam.token.revoked"),
		"停用租户的会话落库不发 token.revoked")
	assert.InDelta(t, 6000, authITMetric(t, e, "iot_iam_sessions_revoked_total", `reason="tenant_disabled"`), 0)
}
