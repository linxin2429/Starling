package biz_test

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// 认证用例测试的公共环境（标识符一律带 auth 前缀，避免与其他子领域的测试冲突）。

var (
	authNow       = time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
	authUserID    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e1")
	authDeptID    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e2")
	authRoleID    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e3")
	authOldSID    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f1")
	authOldSID2   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f2")
	authTrustedIP = netip.MustParseAddr("203.0.113.7")
	errAuthBoom   = errors.New("boom")
)

const (
	authCode     = "acme"
	authUsername = "alice"
	authPassword = "Passw0rd-Alice!"
	authDummy    = "h:dummy-secret"
)

// authTrusted 是可信来源（apigw 令牌伴随）。
var authTrusted = biz.ClientMeta{IP: authTrustedIP, UserAgent: "Mozilla/5.0", Trusted: true}

// authUntrusted 是不可信来源。
var authUntrusted = biz.ClientMeta{Peer: "10.0.0.9"}

// authTenant 返回普通租户 tenantA（编码 acme）。
func authTenant() *biz.Tenant {
	return &biz.Tenant{ID: tenantA, Code: authCode, State: biz.TenantActive}
}

// authPlatformTenant 返回平台租户。
func authPlatformTenant() *biz.Tenant {
	return &biz.Tenant{
		ID: biz.PlatformTenantID, Code: biz.PlatformTenantCode, State: biz.TenantActive, IsPlatform: true,
	}
}

// authUser 返回租户 tid 中口令为 authPassword 的有效用户。
func authUser(tid uuid.UUID) *biz.User {
	return &biz.User{
		ID: authUserID, TenantID: tid, Username: authUsername, DisplayName: "Alice", State: biz.UserActive,
		PasswordHash: "h:" + authPassword, PasswordHistory: []string{"h:" + authPassword},
		PasswordUpdatedAt: authNow.Add(-24 * time.Hour), AuthzVersion: 7, Revision: 4,
		CreatedAt: authNow.Add(-48 * time.Hour), UpdatedAt: authNow.Add(-24 * time.Hour),
	}
}

// authPolicy 返回默认策略（AFTER_FAILURES、阈值 3、上限 5），mutate 可调整。
func authPolicy(mutate func(p *biz.SecurityPolicy)) *biz.SecurityPolicy {
	p := biz.DefaultSecurityPolicy()
	if mutate != nil {
		mutate(&p)
	}
	return &p
}

// authInput 返回 Login 的输入（来源可信、租户 acme、正确口令）。
func authInput(mutate func(in *biz.LoginInput)) biz.LoginInput {
	in := biz.LoginInput{TenantCode: authCode, Username: authUsername, Password: authPassword, Client: authTrusted}
	if mutate != nil {
		mutate(&in)
	}
	return in
}

// authHasher 是可注入错误的口令哈希替身：哈希为 "h:" + 口令，记录 Verify / Hash 的次数。
type authHasher struct {
	verifies, hashes int
	rehash           bool
	verifyErr        error
	hashErr          error
}

func (h *authHasher) Hash(_ context.Context, pw string) (string, error) {
	h.hashes++
	if h.hashErr != nil {
		return "", h.hashErr
	}
	return "h:" + pw, nil
}

func (h *authHasher) Verify(_ context.Context, pw, encoded string) (bool, error) {
	h.verifies++
	if h.verifyErr != nil {
		return false, h.verifyErr
	}
	return encoded == "h:"+pw, nil
}

func (h *authHasher) NeedsRehash(string) bool { return h.rehash }

// authFakeState 是内存中的 Valkey 登录状态：键语义与 data.LoginState 相同（租户存在时按 ID，否则按编码；登录名小写）。
// errs 按操作名注入错误。
type authFakeState struct {
	clk        *clock.Fake
	failures   map[string]int
	ipFailures map[string]int
	locks      map[string]time.Time
	captchas   map[string]string
	saved      map[string]time.Duration
	errs       map[string]error
	calls      map[string]int
}

func newAuthFakeState(clk *clock.Fake) *authFakeState {
	return &authFakeState{
		clk: clk, failures: map[string]int{}, ipFailures: map[string]int{}, locks: map[string]time.Time{},
		captchas: map[string]string{}, saved: map[string]time.Duration{}, errs: map[string]error{},
		calls: map[string]int{},
	}
}

// authSubjectKey 返回登录状态的主体键。
func authSubjectKey(s biz.LoginSubject) string {
	tkey := "code:" + s.TenantCode
	if s.TenantID != uuid.Nil {
		tkey = s.TenantID.String()
	}
	return tkey + "/" + strings.ToLower(s.Username)
}

func (s *authFakeState) op(name string) error {
	s.calls[name]++
	return s.errs[name]
}

func (s *authFakeState) SaveCaptcha(_ context.Context, id, answer string, ttl time.Duration) error {
	if err := s.op("SaveCaptcha"); err != nil {
		return err
	}
	s.captchas[id], s.saved[id] = strings.ToLower(answer), ttl
	return nil
}

func (s *authFakeState) VerifyCaptcha(_ context.Context, id, answer string) (bool, error) {
	if err := s.op("VerifyCaptcha"); err != nil {
		return false, err
	}
	want, ok := s.captchas[id]
	delete(s.captchas, id)
	return ok && strings.EqualFold(want, answer), nil
}

func (s *authFakeState) Failures(_ context.Context, sub biz.LoginSubject) (int, error) {
	if err := s.op("Failures"); err != nil {
		return 0, err
	}
	return s.failures[authSubjectKey(sub)], nil
}

func (s *authFakeState) AddFailure(_ context.Context, sub biz.LoginSubject, _ time.Duration) (int, error) {
	if err := s.op("AddFailure"); err != nil {
		return 0, err
	}
	k := authSubjectKey(sub)
	s.failures[k]++
	return s.failures[k], nil
}

func (s *authFakeState) IPFailures(_ context.Context, ip string) (int, error) {
	if err := s.op("IPFailures"); err != nil {
		return 0, err
	}
	return s.ipFailures[ip], nil
}

func (s *authFakeState) AddIPFailure(_ context.Context, ip string) (int, error) {
	if err := s.op("AddIPFailure"); err != nil {
		return 0, err
	}
	s.ipFailures[ip]++
	return s.ipFailures[ip], nil
}

func (s *authFakeState) LockedUntil(_ context.Context, sub biz.LoginSubject) (time.Time, bool, error) {
	if err := s.op("LockedUntil"); err != nil {
		return time.Time{}, false, err
	}
	until, ok := s.locks[authSubjectKey(sub)]
	if !ok || !until.After(s.clk.Now()) {
		return time.Time{}, false, nil
	}
	return until, true, nil
}

func (s *authFakeState) Lock(_ context.Context, sub biz.LoginSubject, until time.Time) error {
	if err := s.op("Lock"); err != nil {
		return err
	}
	k := authSubjectKey(sub)
	s.locks[k] = until
	delete(s.failures, k)
	return nil
}

func (s *authFakeState) ClearFailures(_ context.Context, sub biz.LoginSubject) error {
	if err := s.op("ClearFailures"); err != nil {
		return err
	}
	delete(s.failures, authSubjectKey(sub))
	return nil
}

func (s *authFakeState) Unlock(_ context.Context, sub biz.LoginSubject) error {
	if err := s.op("Unlock"); err != nil {
		return err
	}
	k := authSubjectKey(sub)
	delete(s.locks, k)
	delete(s.failures, k)
	return nil
}

// authFakeLocal 是进程内失败计数的替身。
type authFakeLocal struct {
	counts  map[string]int
	cleared int
}

func (l *authFakeLocal) Failures(s biz.LoginSubject) int { return l.counts[authSubjectKey(s)] }

func (l *authFakeLocal) AddFailure(s biz.LoginSubject, _ time.Duration) int {
	l.counts[authSubjectKey(s)]++
	return l.counts[authSubjectKey(s)]
}

func (l *authFakeLocal) ClearFailures(s biz.LoginSubject) {
	l.cleared++
	delete(l.counts, authSubjectKey(s))
}

// authFakeLimiter 记录限流调用，errs 按方法名注入错误。
type authFakeLimiter struct {
	calls []string
	errs  map[string]error
}

func (l *authFakeLimiter) call(name string) error {
	l.calls = append(l.calls, name)
	return l.errs[name]
}

func (l *authFakeLimiter) AllowUntrusted(_ context.Context, peer string) error {
	return l.call("untrusted:" + peer)
}

func (l *authFakeLimiter) AllowLoginIP(_ context.Context, ip netip.Addr) error {
	return l.call("ip:" + ip.String())
}

func (l *authFakeLimiter) AllowLoginUser(_ context.Context, s biz.LoginSubject) error {
	return l.call("user:" + authSubjectKey(s))
}

func (l *authFakeLimiter) AllowCaptcha(_ context.Context, ip netip.Addr) error {
	return l.call("captcha:" + ip.String())
}

func (l *authFakeLimiter) AllowRefresh(_ context.Context, sid uuid.UUID) error {
	return l.call("refresh:" + sid.String())
}

// authRateLimited 返回限流拒绝（与 ratelimit.Result.Err 相同的 reason 与 metadata）。
func authRateLimited() error {
	return errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁").WithMetadata("retry_after_ms", "1500")
}

// authFakeSigner 记录签发的声明。
type authFakeSigner struct {
	claims []biz.AccessClaims
	err    error
	clk    *clock.Fake
}

func (s *authFakeSigner) Sign(c biz.AccessClaims) (string, time.Time, error) {
	if s.err != nil {
		return "", time.Time{}, s.err
	}
	s.claims = append(s.claims, c)
	return "at:" + c.SessionID.String(), s.clk.Now().Add(15 * time.Minute), nil
}

// authFakeCodec 以可读文本编码 refresh token：rt:<租户>:<会话>:<代数>:<MAC>，MAC 为盐的前 4 字节（确定性，
// 改盐即校验失败）；Decode 解析同样的格式，其他文本为 REFRESH_TOKEN_INVALID。
type authFakeCodec struct{}

func (authFakeCodec) NewSalt() ([]byte, error) {
	return []byte("salt-0123456789abcdef0123456789ab"), nil
}

func (authFakeCodec) Encode(tid, sid uuid.UUID, gen int64, salt []byte) (string, error) {
	return "rt:" + tid.String() + ":" + sid.String() + ":" + strconv.FormatInt(gen, 10) + ":" + string(salt[:4]), nil
}

func (authFakeCodec) Decode(raw string) (biz.RefreshToken, error) {
	parts := strings.Split(raw, ":")
	if len(parts) != 5 || parts[0] != "rt" {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	tid, terr := uuid.Parse(parts[1])
	sid, serr := uuid.Parse(parts[2])
	gen, gerr := strconv.ParseInt(parts[3], 10, 64)
	if terr != nil || serr != nil || gerr != nil || gen < 1 {
		return biz.RefreshToken{}, biz.ErrRefreshTokenInvalid
	}
	return biz.RefreshToken{KeyID: "k1", TenantID: tid, SessionID: sid, Generation: gen, MAC: []byte(parts[4])}, nil
}

func (authFakeCodec) Verify(t biz.RefreshToken, salt []byte) bool {
	return len(salt) >= 4 && bytes.Equal(t.MAC, salt[:4])
}

// authFakeCaptchas 返回固定的验证码。
type authFakeCaptchas struct{ err error }

func (c authFakeCaptchas) New() (biz.Captcha, error) {
	if c.err != nil {
		return biz.Captcha{}, c.err
	}
	return biz.Captcha{ID: "cap-1", Answer: "AB3CD", ContentType: "image/png", Image: []byte{0x89, 'P'}}, nil
}

// authFakeMetrics 记录认证指标。
type authFakeMetrics struct {
	attempts  []string
	dbLocked  int
	issued    map[string]int
	refreshed []string
	padm      int
	fallbacks map[string]int
	durations []time.Duration
}

func (m *authFakeMetrics) LoginAttempt(result string, platform bool, d time.Duration) {
	p := "tenant"
	if platform {
		p = "platform"
	}
	m.attempts = append(m.attempts, result+"/"+p)
	m.durations = append(m.durations, d)
}
func (m *authFakeMetrics) LoginDBLocked()               { m.dbLocked++ }
func (m *authFakeMetrics) TokenIssued(kind string)      { m.issued[kind]++ }
func (m *authFakeMetrics) TokenRefreshed(result string) { m.refreshed = append(m.refreshed, result) }
func (m *authFakeMetrics) PlatformAdminLogin()          { m.padm++ }
func (m *authFakeMetrics) ValkeyFallback(c string)      { m.fallbacks[c]++ }

// authEnv 是认证用例的测试环境：仓储与审计为 mock，Valkey、限流、令牌、哈希与指标为记录型替身。
type authEnv struct {
	t        *testing.T
	clk      *clock.Fake
	tenants  *mock.MockTenantReader
	policies *mock.MockPolicyReader
	users    *mock.MockUserRepo
	auth     *mock.MockAuthRepo
	sessions *mock.MockSessionRepo
	settings *mock.MockPermVersionReader
	roles    *mock.MockRoleRepo
	deps     *mock.MockDepartmentRepo
	revoker  *mock.MockSessionRevokeRepo
	auditor  *mock.MockAuditor
	logWrite *mock.MockLoginLogWriter
	events   *recordingEvents
	hasher   *authHasher
	state    *authFakeState
	local    *authFakeLocal
	limiter  *authFakeLimiter
	signer   *authFakeSigner
	captchas *authFakeCaptchas
	metrics  *authFakeMetrics
	tx       *fakeTx
	ids      *seqIDs
	bounds   biz.PolicyBounds
	defCode  string
	logs     []biz.LoginLogEntry
	logCtxBy []string
	inserted []*biz.Session
	rehashes []string
	audits   []biz.AuditEntry
}

func newAuthEnv(t *testing.T) *authEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	clk := clock.NewFake(authNow)
	e := &authEnv{
		t: t, clk: clk, tenants: mock.NewMockTenantReader(ctrl), policies: mock.NewMockPolicyReader(ctrl),
		users: mock.NewMockUserRepo(ctrl), auth: mock.NewMockAuthRepo(ctrl), sessions: mock.NewMockSessionRepo(ctrl),
		settings: mock.NewMockPermVersionReader(ctrl), roles: mock.NewMockRoleRepo(ctrl),
		deps: mock.NewMockDepartmentRepo(ctrl), revoker: mock.NewMockSessionRevokeRepo(ctrl),
		auditor: mock.NewMockAuditor(ctrl), logWrite: mock.NewMockLoginLogWriter(ctrl), events: &recordingEvents{},
		hasher: &authHasher{}, state: newAuthFakeState(clk), local: &authFakeLocal{counts: map[string]int{}},
		limiter: &authFakeLimiter{errs: map[string]error{}}, signer: &authFakeSigner{clk: clk},
		captchas: &authFakeCaptchas{},
		metrics:  &authFakeMetrics{issued: map[string]int{}, fallbacks: map[string]int{}},
		tx:       &fakeTx{}, ids: &seqIDs{n: 0x90}, bounds: biz.DefaultPolicyBounds(),
	}
	return e
}

// uc 按当前配置构造认证用例。
func (e *authEnv) uc() *biz.AuthUsecase {
	grants := biz.NewSubjectGrants(e.roles, e.deps, biz.NewDataScopeComposer(nil))
	versions := biz.NewVersions(nil, e.revoker, nil, e.events, nil)
	passwords := biz.NewPasswords(e.hasher, weakSet{"password123!": true})
	return biz.NewAuthUsecase(biz.AuthDeps{
		Tx: e.tx, Tenants: e.tenants, Policies: e.policies, Bounds: e.bounds, DefaultTenantCode: e.defCode,
		Users: e.users, Auth: e.auth, Sessions: e.sessions, Settings: e.settings, Grants: grants, Versions: versions,
		Auditor: e.auditor, LoginLog: e.logWrite, Passwords: passwords, DummyHash: authDummy, LoginState: e.state,
		Local: e.local, Limiter: e.limiter, Captchas: e.captchas, CaptchaTTL: 2 * time.Minute,
		AccessTokens: e.signer, RefreshTokens: authFakeCodec{}, ReuseGrace: 5 * time.Second,
		Metrics: e.metrics, Clock: e.clk, IDs: e.ids,
	})
}

// recordLogs 记录全部登录日志（含写入时 context 的操作者）。
func (e *authEnv) recordLogs() {
	e.logWrite.EXPECT().WriteLoginLog(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, entry biz.LoginLogEntry) error {
			e.logs = append(e.logs, entry)
			e.logCtxBy = append(e.logCtxBy, biz.CreatedBy(ctx))
			return nil
		}).AnyTimes()
}

// recordAudits 记录审计（times 为期望的 Record 调用次数）。
func (e *authEnv) recordAudits(times int) {
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, entries ...biz.AuditEntry) error {
			e.audits = append(e.audits, entries...)
			require.Equal(e.t, "user:"+authUserID.String(), biz.CreatedBy(ctx), "审计在被认证用户之下写入")
			return nil
		}).Times(times)
}

// knownTenant 登记按编码读取租户 t。
func (e *authEnv) knownTenant(t *biz.Tenant) {
	e.tenants.EXPECT().GetTenantByCode(gomock.Any(), t.Code).Return(t, nil).AnyTimes()
}

// unknownTenant 登记编码 code 不存在。
func (e *authEnv) unknownTenant(code string) {
	e.tenants.EXPECT().GetTenantByCode(gomock.Any(), code).Return(nil, biz.ErrTenantNotFound).AnyTimes()
}

// snapshot 登记只读快照的两条查询（policy 为 nil 表示未存储；user 为 nil 表示不存在）。
func (e *authEnv) snapshot(tid uuid.UUID, policy *biz.SecurityPolicy, user *biz.User) {
	if policy == nil {
		e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tid).
			Return(nil, biz.ErrTenantNotFound).AnyTimes()
	} else {
		e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tid).Return(policy, nil).AnyTimes()
	}
	if user == nil {
		e.users.EXPECT().GetUserByUsername(gomock.Any(), tid, authUsername, biz.LockNone).
			Return(nil, biz.ErrUserNotFound).AnyTimes()
	} else {
		e.users.EXPECT().GetUserByUsername(gomock.Any(), tid, user.Username, biz.LockNone).
			Return(user, nil).AnyTimes()
	}
}

// failureRecorded 登记一次库内失败计数。
func (e *authEnv) failureRecorded(tid uuid.UUID, times int) {
	e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tid, authUserID, gomock.Any(), gomock.Any()).
		Return(nil, nil).Times(times)
}

// authSessionSetup 是会话事务的准备。
type authSessionSetup struct {
	tenant *biz.Tenant
	// locked 为锁内读到的用户（nil 表示与快照相同）。
	locked *biz.User
	roles  []*biz.Role
	active []uuid.UUID
	// revoke 为期望挤下线的会话（nil 表示不挤下线）。
	revoke []uuid.UUID
}

// session 登记会话事务的全部读取与写入（任意顺序，顺序由专门的用例断言）。
func (e *authEnv) session(s authSessionSetup, user *biz.User) {
	tid := s.tenant.ID
	locked := s.locked
	if locked == nil {
		locked = user.Clone()
	}
	e.auth.EXPECT().ShareTenant(gomock.Any(), tid).Return(s.tenant, nil)
	e.users.EXPECT().GetUser(gomock.Any(), tid, authUserID, biz.LockUpdate).Return(locked, nil)
	e.settings.EXPECT().GetTenantSetting(gomock.Any(), tid).
		Return(&biz.TenantSetting{TenantID: tid, PermVersion: 11}, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tid, biz.SubjectUser, authUserID).Return(s.roles, nil)
	e.sessions.EXPECT().ActiveSessionIDs(gomock.Any(), tid, authUserID, authNow).Return(s.active, nil)
	if s.revoke != nil {
		e.revoker.EXPECT().RevokeSessions(gomock.Any(), tid, authUserID, s.revoke, "session_limit").
			Return(s.revoke, nil)
	}
	e.sessions.EXPECT().InsertSession(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, ss *biz.Session) error {
			require.Equal(e.t, "user:"+authUserID.String(), biz.CreatedBy(ctx), "会话在被认证用户之下写入")
			e.inserted = append(e.inserted, ss)
			return nil
		})
	e.auth.EXPECT().RecordLoginSuccess(gomock.Any(), tid, authUserID, authNow, gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _, _ uuid.UUID, _ time.Time, _ netip.Addr, rehash string) error {
			e.rehashes = append(e.rehashes, rehash)
			return nil
		})
}

// requireAuthReason 断言错误的 reason 与 metadata（md 为 nil 时不比较 metadata）。
func requireAuthReason(t *testing.T, err error, reason string, md map[string]string) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, reason, errorx.ReasonOf(err), err.Error())
	switch {
	case md == nil:
	case len(md) == 0:
		require.Empty(t, errorx.From(err).Metadata())
	default:
		require.Equal(t, md, errorx.From(err).Metadata())
	}
}

// authPrincipalCtx 返回带 apigw 服务主体的 context（匿名方法上可能携带）。
func authPrincipalCtx(t *testing.T) context.Context {
	return principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: "apigw"})
}
