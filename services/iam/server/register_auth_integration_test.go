//go:build integration

package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"image/png"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/pkg/ratelimit"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// authITPassword 满足默认口令策略。
const authITPassword = "Str0ng-Secret!x"

// authITUserAgent 是 apigw 转发的 User-Agent。
const authITUserAgent = "it-agent/1.0"

// authITIPSeq 为 authITNewIP 分配地址：IP 维度的失败计数跨租户、窗口 15 分钟，且与登录名计数使用同一个验证码阈值，
// 凡会产生凭据失败的用例都使用未用过的地址，避免互相触发验证码。
var authITIPSeq atomic.Int64

// authITNewIP 返回一个未用过的 198.18.0.0/15 地址。
func authITNewIP() string {
	n := authITIPSeq.Add(1)
	return fmt.Sprintf("198.%d.%d.%d", 18+(n>>16)&1, (n>>8)&0xff, n&0xff)
}

// authITServer 启动 iam：登录限流调到每秒 1000（专门的限流用例再调回），键哈希密钥每个实例独立（限流、失败计数与锁标记
// 的 Valkey 键与其他用例互不影响）。
func authITServer(t *testing.T, mutate func(c *conf.Config)) *testEnv {
	t.Helper()
	return startServerWith(t, func(c *conf.Config) {
		c.Login.IPLimit = ratelimit.PerSecond(1000)
		c.Login.UserLimit = ratelimit.PerSecond(1000)
		c.Login.UntrustedLimit = ratelimit.PerSecond(1000)
		c.Login.KeyHashKey = "keyhash-" + uuid.NewString()
		if mutate != nil {
			mutate(c)
		}
	})
}

// authITCtx 返回带 apigw 服务令牌、客户端 IP 与 User-Agent 的出站 context（来源可信）。
func authITCtx(t *testing.T, e *testEnv, ip string) context.Context {
	t.Helper()
	ctx := withToken(e.apigw.token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"}))
	return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderClientIP, ip, grpcx.HeaderUserAgent, authITUserAgent)
}

// authITDecode 用 JWKS 同一密钥集校验并解析访问令牌。
func authITDecode(t *testing.T, e *testEnv, token string) *authn.UserClaims {
	t.Helper()
	keys, err := userKeySet(e.cfg.JWT)
	require.NoError(t, err)
	v, err := authn.NewUserTokenVerifier(e.cfg.UserToken, keys, clock.Real())
	require.NoError(t, err)
	c, err := v.Verify(context.Background(), token)
	require.NoError(t, err)
	return c
}

// authITSessionID 返回 AuthTokens.session（users/{user}/sessions/{session}）中的会话 ID。
func authITSessionID(t *testing.T, tokens *iamv1.AuthTokens) uuid.UUID {
	t.Helper()
	name := tokens.GetSession()
	return uuid.MustParse(name[strings.LastIndexByte(name, '/')+1:])
}

// authITErr 返回 gRPC 错误转换后的领域错误。
func authITErr(err error) *errorx.Error { return grpcx.FromError(err) }

// authITMetric 读取 /metrics 中名称为 name、包含全部 labels 片段的样本之和（不存在时为 0）。
func authITMetric(t *testing.T, e *testEnv, name string, labels ...string) float64 {
	t.Helper()
	resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试
	require.NoError(t, err)
	defer resp.Body.Close()
	var sum float64
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}
		matched := true
		for _, l := range labels {
			matched = matched && strings.Contains(line, l)
		}
		if matched {
			v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
			require.NoError(t, err, line)
			sum += v
		}
	}
	require.NoError(t, sc.Err())
	return sum
}

// authITFixture 是认证装配用例的数据准备：租户、完整安全策略、用户（口令哈希与服务端参数相同，不触发 rehash）与
// 预置验证码。
type authITFixture struct {
	e      *testEnv
	tenant uuid.UUID
	code   string
	users  *userITFixture
	auth   iamv1.AuthServiceClient
	ls     *data.LoginState
	hash   string
}

// newAuthITFixture 创建编码为 code（为空时随机）的普通租户并写入默认安全策略（mutate 可调整）。
func newAuthITFixture(t *testing.T, e *testEnv, code string, mutate func(p *biz.SecurityPolicy)) *authITFixture {
	t.Helper()
	if code == "" {
		code = "a" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	}
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{Code: code, Plan: "standard"})
	f := authITFixtureOf(t, e, tenant, code)
	f.setPolicy(t, mutate)
	return f
}

// authITFixtureOf 返回已有租户的夹具。
func authITFixtureOf(t *testing.T, e *testEnv, tenant uuid.UUID, code string) *authITFixture {
	t.Helper()
	h, err := crypto.NewPasswordHasher(e.cfg.Password.Hash)
	require.NoError(t, err)
	hash, err := h.Hash(authITPassword)
	require.NoError(t, err)
	users := newUserITFixture(e, tenant)
	return &authITFixture{
		e: e, tenant: tenant, code: code, users: users, auth: iamv1.NewAuthServiceClient(e.conn),
		ls: users.loginState(t), hash: hash,
	}
}

// setPolicy 写入完整的默认安全策略（mutate 可调整）。
func (f *authITFixture) setPolicy(t *testing.T, mutate func(p *biz.SecurityPolicy)) {
	t.Helper()
	p := biz.DefaultSecurityPolicy()
	if mutate != nil {
		mutate(&p)
	}
	setTenantPolicy(t, f.e, f.tenant, &p)
}

// user 写入口令为 authITPassword 的有效用户（mutate 可调整），返回 ID。
func (f *authITFixture) user(t *testing.T, username string, mutate func(u *biz.User)) uuid.UUID {
	t.Helper()
	now, id := time.Now().UTC(), uuid.Must(uuid.NewV7())
	u := &biz.User{
		ID: id, TenantID: f.tenant, Username: username, DisplayName: "用户 " + username, State: biz.UserActive,
		PasswordHash: f.hash, PasswordUpdatedAt: now, PasswordHistory: []string{f.hash}, AuthzVersion: 1,
		Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: "system:test", UpdatedBy: "system:test",
	}
	if mutate != nil {
		mutate(u)
	}
	err := f.users.tx.InTx(context.Background(), f.tenant, func(ctx context.Context) error {
		return data.NewUserRepo(f.users.d).InsertUsers(ctx, []*biz.User{u})
	})
	require.NoError(t, err)
	return id
}

// bind 为用户绑定角色。
func (f *authITFixture) bind(t *testing.T, userID, roleID uuid.UUID) {
	t.Helper()
	err := f.users.tx.InTx(context.Background(), f.tenant, func(ctx context.Context) error {
		return data.NewRoleRepo(f.users.d).InsertSubjectBindings(ctx, f.tenant, biz.SubjectUser,
			map[uuid.UUID][]uuid.UUID{userID: {roleID}})
	})
	require.NoError(t, err)
}

// captcha 预置一个验证码（与服务端相同的 captcha.key），返回 ID 与答案。
func (f *authITFixture) captcha(ctx context.Context, t *testing.T) (string, string) {
	t.Helper()
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	require.NoError(t, f.ls.SaveCaptcha(ctx, id, "ABCDE", time.Minute))
	return id, "abcde"
}

// subject 返回租户内登录名的登录状态主体。
func (f *authITFixture) subject(username string) biz.LoginSubject {
	return biz.LoginSubject{TenantID: f.tenant, TenantCode: f.code, Username: username}
}

// login 以 username / password 登录本租户。
func (f *authITFixture) login(ctx context.Context, username, password string) (*iamv1.AuthTokens, error) {
	resp, err := f.auth.Login(ctx, &iamv1.LoginRequest{Tenant: f.code, Username: username, Password: password})
	return resp.GetTokens(), err
}

// loginCaptcha 带预置验证码登录。
func (f *authITFixture) loginCaptcha(ctx context.Context, t *testing.T, username, password string,
) (*iamv1.AuthTokens, error) {
	t.Helper()
	id, answer := f.captcha(ctx, t)
	resp, err := f.auth.Login(ctx, &iamv1.LoginRequest{
		Tenant: f.code, Username: username, Password: password, CaptchaId: id, CaptchaAnswer: answer,
	})
	return resp.GetTokens(), err
}

// session 读取会话。
func (f *authITFixture) session(t *testing.T, id uuid.UUID) *biz.Session {
	t.Helper()
	var s *biz.Session
	err := f.users.tx.InSnapshot(context.Background(), f.tenant, func(ctx context.Context) error {
		var err error
		s, err = data.NewSessionRepo(f.users.d).GetSession(ctx, f.tenant, id, biz.LockNone)
		return err
	})
	require.NoError(t, err)
	return s
}

// getUser 读取用户。
func (f *authITFixture) getUser(t *testing.T, id uuid.UUID) *biz.User {
	t.Helper()
	var u *biz.User
	err := f.users.tx.InSnapshot(context.Background(), f.tenant, func(ctx context.Context) error {
		var err error
		u, err = data.NewUserRepo(f.users.d).GetUser(ctx, f.tenant, id, biz.LockNone)
		return err
	})
	require.NoError(t, err)
	return u
}

// exec 在本租户事务中执行 SQL（模拟时间推进等）。
func (f *authITFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	err := f.e.db.App.InTx(db.WithTenant(context.Background(), f.tenant.String()), func(ctx context.Context) error {
		return f.e.db.App.Conn(ctx).Exec(sql, args...).Error
	})
	require.NoError(t, err)
}

// authITLogRow 是 login_log 的一行。
type authITLogRow struct {
	Username            string
	Event               string
	Result              string
	FailureReason       string
	UserID              *uuid.UUID
	SessionID           *uuid.UUID
	ClientIP            *string
	UserAgent           string
	AttemptedTenantCode *string
	CreatedBy           string
}

// authITLogs 返回租户 tenant 中满足 where（以 AND 拼接）的登录日志（按时间顺序）。
func authITLogs(t *testing.T, e *testEnv, tenant uuid.UUID, where string, args ...any) []authITLogRow {
	t.Helper()
	var rows []authITLogRow
	sql := `SELECT username, event, result, failure_reason, user_id, session_id, host(client_ip) AS client_ip, user_agent,
attempted_tenant_code, created_by FROM login_log WHERE tenant_id = ?`
	if where != "" {
		sql += " AND " + where
	}
	err := e.db.App.InTx(db.WithTenant(context.Background(), tenant.String()), func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Raw(sql+" ORDER BY created_at, id", append([]any{tenant}, args...)...).
			Scan(&rows).Error
	})
	require.NoError(t, err)
	return rows
}

// authITOutboxCount 返回租户 outbox 中 subject 以 prefix 开头的行数。
func authITOutboxCount(t *testing.T, e *testEnv, tenant uuid.UUID, prefix string) int {
	t.Helper()
	n := 0
	for _, row := range deptOutbox(t, e, tenant) {
		if strings.HasPrefix(row.Subject, prefix) {
			n++
		}
	}
	return n
}

// TestAuthServiceSource 覆盖第 9.1 节的匿名方法（GenerateCaptcha、Login、ChangeExpiredPassword）：无令牌可调用且来源不可信；
// apigw 令牌伴随的客户端 IP 被采信（会话与登录日志记录该 IP）；其他服务令牌、受众为 iot-internal 的令牌均按不可信处理。
func TestAuthServiceSource(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", nil)

	trustedIP := authITNewIP()
	withIP := func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderClientIP, trustedIP,
			grpcx.HeaderUserAgent, authITUserAgent)
	}
	ks, err := authn.NewKeySet(&e.apigw.key)
	require.NoError(t, err)
	foreign, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	replayed, _, err := foreign.Issue(&principal.Principal{Type: principal.TypeService, ID: "apigw"})
	require.NoError(t, err)
	cases := []struct {
		name    string
		ctx     context.Context
		trusted bool
	}{
		{"无令牌", context.Background(), false},
		{"apigw 令牌 + 客户端 IP", authITCtx(t, e, trustedIP), true},
		{"device 服务令牌 + 客户端 IP", withIP(withToken(e.device.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "device",
		}))), false},
		{"受众为 iot-internal 的 apigw 令牌被忽略", withIP(withToken(replayed)), false},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			captcha, err := f.auth.GenerateCaptcha(c.ctx, &iamv1.GenerateCaptchaRequest{})
			require.NoError(t, err)
			_, err = png.Decode(bytes.NewReader(captcha.GetImage()))
			require.NoError(t, err)

			username := fmt.Sprintf("src%d", i)
			f.user(t, username, nil)
			tokens, err := f.login(c.ctx, username, authITPassword)
			require.NoError(t, err)
			sid := authITSessionID(t, tokens)
			s := f.session(t, sid)
			logs := authITLogs(t, e, f.tenant, "session_id = ?", sid)
			require.Len(t, logs, 1)

			expired := username + "x"
			f.user(t, expired, func(u *biz.User) { u.PasswordChangeRequired = true })
			resp, err := f.auth.ChangeExpiredPassword(c.ctx, &iamv1.ChangeExpiredPasswordRequest{
				Tenant: f.code, Username: expired, Password: authITPassword, NewPassword: "N3w-Secret-Kiwi!",
			})
			require.NoError(t, err)
			changed := authITLogs(t, e, f.tenant, "session_id = ?", authITSessionID(t, resp.GetTokens()))
			require.Len(t, changed, 1)
			assert.Equal(t, "change_expired_password", changed[0].Event)

			if c.trusted {
				assert.Equal(t, trustedIP, s.ClientIP.String())
				assert.Equal(t, authITUserAgent, s.UserAgent)
				for _, l := range []authITLogRow{logs[0], changed[0]} {
					require.NotNil(t, l.ClientIP)
					assert.Equal(t, trustedIP, *l.ClientIP)
					assert.Equal(t, authITUserAgent, l.UserAgent)
				}
				return
			}
			assert.False(t, s.ClientIP.IsValid(), "不可信来源不写入会话")
			assert.Empty(t, s.UserAgent)
			for _, l := range []authITLogRow{logs[0], changed[0]} {
				assert.Nil(t, l.ClientIP, "不可信来源不写入登录日志")
				assert.Empty(t, l.UserAgent)
			}
		})
	}
}

// TestAuthLoginIntegration 覆盖第 9.2 节：成功登录的令牌声明、会话、登录日志、认证列与失败计数；会话上限；默认租户编码；
// 禁用用户；停用租户。
func TestAuthLoginIntegration(t *testing.T) {
	code := "d" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	e := authITServer(t, func(c *conf.Config) { c.Login.DefaultTenantCode = code })
	x := newTenantITEnv(t, e)
	f := newAuthITFixture(t, e, code, func(p *biz.SecurityPolicy) { p.Session.MaxSessionsPerUser = 2 })

	t.Run("成功", func(t *testing.T) {
		uid := f.user(t, "alice", nil)
		role := f.users.role(t, "ops", "device:*:*")
		f.bind(t, uid, role)
		sub := f.subject("alice")
		for range 2 {
			_, err := f.ls.AddFailure(context.Background(), sub, time.Minute)
			require.NoError(t, err)
		}
		before := f.getUser(t, uid)
		ip := authITNewIP()
		start := time.Now()
		tokens, err := f.login(authITCtx(t, e, ip), " Alice ", authITPassword)
		require.NoError(t, err)

		sid := authITSessionID(t, tokens)
		assert.Equal(t, "Bearer", tokens.GetTokenType())
		assert.Equal(t, "users/"+uid.String()+"/sessions/"+sid.String(), tokens.GetSession())
		assert.WithinDuration(t, start.Add(15*time.Minute), tokens.GetAccessTokenExpireTime().AsTime(), time.Minute)
		assert.WithinDuration(t, start.Add(2*time.Hour), tokens.GetRefreshTokenExpireTime().AsTime(), time.Minute)
		assert.WithinDuration(t, before.PasswordUpdatedAt.Add(90*24*time.Hour),
			tokens.GetPasswordExpireTime().AsTime(), time.Second)
		assert.True(t, strings.HasPrefix(tokens.GetRefreshToken(), "rt1.r1."))

		claims := authITDecode(t, e, tokens.GetAccessToken())
		pv := cmdITScalar[int64](t, e.db, f.tenant, "SELECT perm_version FROM tenant_setting WHERE tenant_id = ?", f.tenant)
		assert.Equal(t, uid.String(), claims.Subject)
		assert.Equal(t, f.tenant.String(), claims.TenantID)
		assert.Equal(t, sid.String(), claims.SessionID)
		assert.Equal(t, []string{"ops"}, claims.Roles)
		assert.Equal(t, principal.ScopeAll, claims.DataScope)
		assert.Empty(t, claims.OrgIDs)
		assert.Equal(t, pv, claims.PermVersion)
		assert.Equal(t, before.AuthzVersion, claims.UserVersion)
		assert.Equal(t, []string{"pwd"}, claims.AMR)
		assert.False(t, claims.PlatformAdmin)

		s := f.session(t, sid)
		assert.Equal(t, biz.SessionActive, s.State)
		assert.Equal(t, uid, s.UserID)
		assert.Equal(t, []string{"pwd"}, s.AuthMethods)
		assert.Equal(t, ip, s.ClientIP.String())
		assert.Equal(t, authITUserAgent, s.UserAgent)
		assert.Len(t, s.RefreshSalt, 32)
		assert.Equal(t, int64(1), s.RefreshGeneration)
		assert.Equal(t, int64(1), s.Revision)
		assert.Equal(t, "user:"+uid.String(), s.CreatedBy)
		assert.Equal(t, "user:"+uid.String(), s.UpdatedBy)
		assert.WithinDuration(t, s.CreatedAt.Add(2*time.Hour), s.IdleExpireAt, time.Second)
		assert.WithinDuration(t, s.CreatedAt.Add(7*24*time.Hour), s.AbsoluteExpireAt, time.Second)

		logs := authITLogs(t, e, f.tenant, "user_id = ?", uid)
		require.Len(t, logs, 1)
		assert.Equal(t, authITLogRow{
			Username: "alice", Event: "login", Result: "succeeded", UserID: &uid, SessionID: &sid, ClientIP: &ip,
			UserAgent: authITUserAgent, CreatedBy: "user:" + uid.String(),
		}, logs[0])

		after := f.getUser(t, uid)
		require.NotNil(t, after.LastLoginAt)
		assert.Equal(t, ip, after.LastLoginIP.String())
		assert.Equal(t, before.Revision, after.Revision, "认证列不递增 revision")
		assert.Equal(t, before.UpdatedBy, after.UpdatedBy)
		assert.True(t, before.UpdatedAt.Equal(after.UpdatedAt))
		n, err := f.ls.Failures(context.Background(), sub)
		require.NoError(t, err)
		assert.Zero(t, n, "Valkey 失败计数被清除")
	})

	t.Run("会话上限挤下线最早的会话", func(t *testing.T) {
		uid := f.user(t, "carol", nil)
		sids := make([]uuid.UUID, 0, 3)
		for range 3 {
			tokens, err := f.login(authITCtx(t, e, authITNewIP()), "carol", authITPassword)
			require.NoError(t, err)
			sids = append(sids, authITSessionID(t, tokens))
		}
		first := f.session(t, sids[0])
		assert.Equal(t, biz.SessionRevoked, first.State)
		assert.Equal(t, "session_limit", first.RevokeReason)
		for _, sid := range sids[1:] {
			assert.Equal(t, biz.SessionActive, f.session(t, sid).State)
		}
		events := x.domainEvents(t, f.tenant, "dom.iam.token.revoked")
		require.Len(t, events, 1)
		p := &iamv1.TokenRevokedPayload{}
		require.NoError(t, events[0].GetPayload().UnmarshalTo(p))
		assert.Equal(t, uid.String(), p.GetUserId())
		assert.Equal(t, []string{sids[0].String()}, p.GetSessionIds())
		assert.Equal(t, iamv1.TokenRevokedPayload_REASON_SESSION_LIMIT, p.GetReason())
	})

	t.Run("默认租户编码", func(t *testing.T) {
		f.user(t, "dora", nil)
		resp, err := f.auth.Login(authITCtx(t, e, authITNewIP()), &iamv1.LoginRequest{
			Username: "dora", Password: authITPassword,
		})
		require.NoError(t, err)
		assert.Equal(t, f.tenant.String(), authITDecode(t, e, resp.GetTokens().GetAccessToken()).TenantID)
	})

	t.Run("禁用用户", func(t *testing.T) {
		f.user(t, "erin", func(u *biz.User) { u.State = biz.UserDisabled })
		_, err := f.login(authITCtx(t, e, authITNewIP()), "erin", authITPassword)
		assert.Equal(t, "USER_DISABLED", authITErr(err).Reason())
	})

	t.Run("停用租户", func(t *testing.T) {
		f.user(t, "fred", nil)
		padm := x.user(t, func(p *principal.Principal) {
			p.TenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
		})
		_, err := x.tenants.DisableTenant(padm, &iamv1.DisableTenantRequest{Name: "tenants/" + f.tenant.String()})
		require.NoError(t, err)
		_, err = f.login(authITCtx(t, e, authITNewIP()), "fred", authITPassword)
		assert.Equal(t, "TENANT_DISABLED", authITErr(err).Reason())
		_, err = f.login(authITCtx(t, e, authITNewIP()), "fred", "Wrong-Passw0rd!")
		assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason())
	})
}

// TestAuthPlatformBootstrapLogin 覆盖平台引导（G7）：bootstrap 的超级管理员（平台租户验证码恒为 ALWAYS）Login 返回
// PASSWORD_EXPIRED，经 ChangeExpiredPassword 完成首次登录（padm 令牌、两条审计、告警指标），之后以新口令登录；
// 平台租户强制白名单：白名单清空后正确口令返回 LOGIN_IP_DENIED。
func TestAuthPlatformBootstrapLogin(t *testing.T) {
	e := authITServer(t, func(c *conf.Config) { c.Platform.RequireLoginAllowlist = true })
	platform := biz.PlatformTenantID
	_, err := runIAM(t, staticLoader(*e.cfg), "bootstrap", "--admin-password-file", writeSecret(t, cmdITPassword+"\n"),
		"--admin-username", "root", "--platform-login-cidrs", "192.0.2.0/24")
	require.NoError(t, err)
	f := authITFixtureOf(t, e, platform, biz.PlatformTenantCode)
	uid := cmdITScalar[uuid.UUID](t, e.db, platform, "SELECT id FROM iam_user WHERE username = 'root'")
	ctx := authITCtx(t, e, "192.0.2.10")

	_, err = f.login(ctx, "root", cmdITPassword)
	assert.Equal(t, "CAPTCHA_REQUIRED", authITErr(err).Reason(), "平台租户验证码恒为 ALWAYS")
	_, err = f.loginCaptcha(ctx, t, "root", cmdITPassword)
	assert.Equal(t, "PASSWORD_EXPIRED", authITErr(err).Reason())

	auditsBefore := authITOutboxCount(t, e, platform, "audit.")
	const newPassword = "Fresh-Batt3ry-Staple!"
	id, answer := f.captcha(ctx, t)
	resp, err := f.auth.ChangeExpiredPassword(ctx, &iamv1.ChangeExpiredPasswordRequest{
		Tenant: biz.PlatformTenantCode, Username: "root", Password: cmdITPassword, NewPassword: newPassword,
		CaptchaId: id, CaptchaAnswer: answer,
	})
	require.NoError(t, err)
	claims := authITDecode(t, e, resp.GetTokens().GetAccessToken())
	assert.True(t, claims.PlatformAdmin)
	assert.Equal(t, platform.String(), claims.TenantID)
	assert.Equal(t, []string{biz.TemplatePlatformSuperAdmin}, claims.Roles)
	assert.Equal(t, auditsBefore+2, authITOutboxCount(t, e, platform, "audit."), "padm 过期改密恰好两条审计")
	for _, subject := range []string{"audit.iam.user.password_changed", "audit.iam.session.created"} {
		recs := cmdITAudits(t, e.db, platform, subject)
		require.Len(t, recs, 1, subject)
		assert.Equal(t, platform.String(), recs[0].GetActorTenantId(), subject)
		assert.Equal(t, uid.String(), recs[0].GetActor().GetId(), subject)
		assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, recs[0].GetActor().GetType(), subject)
	}
	created := cmdITAudits(t, e.db, platform, "audit.iam.session.created")[0]
	assert.Equal(t, "users/"+uid.String()+"/sessions/"+authITSessionID(t, resp.GetTokens()).String(),
		created.GetResourceName())
	assert.NotContains(t, created.GetNewValue().String(), "salt", "会话审计值不含盐")
	assert.InDelta(t, 1, authITMetric(t, e, "iot_iam_platform_admin_logins_total"), 0)
	assert.False(t, f.getUser(t, uid).PasswordChangeRequired)

	tokens, err := f.loginCaptcha(ctx, t, "root", newPassword)
	require.NoError(t, err)
	assert.True(t, authITDecode(t, e, tokens.GetAccessToken()).PlatformAdmin)
	assert.InDelta(t, 2, authITMetric(t, e, "iot_iam_platform_admin_logins_total"), 0)

	// 平台租户强制白名单：白名单为空时正确口令也被拒绝。
	b := policyBounds(e.cfg)
	p := b.Effective(&b.Defaults, true)
	p.LoginIPAllowlist = nil
	setTenantPolicy(t, e, platform, &p)
	_, err = f.loginCaptcha(ctx, t, "root", newPassword)
	assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason())
}
