package service

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

func TestAuthClientMeta(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		ci   *grpcx.ClientInfo
		want biz.ClientMeta
	}{
		{"没有客户端信息", nil, biz.ClientMeta{}},
		{
			"可信", &grpcx.ClientInfo{IP: "203.0.113.7", UserAgent: "Mozilla/5.0", Trusted: true},
			biz.ClientMeta{IP: netip.MustParseAddr("203.0.113.7"), UserAgent: "Mozilla/5.0", Trusted: true},
		},
		{
			"可信的 IPv4 映射地址还原", &grpcx.ClientInfo{IP: "::ffff:203.0.113.7", Trusted: true},
			biz.ClientMeta{IP: netip.MustParseAddr("203.0.113.7"), Trusted: true},
		},
		{
			"按字节截断产生的非法 UTF-8 被去掉", &grpcx.ClientInfo{IP: "2001:db8::1", UserAgent: "浏览器\xe4\xb8", Trusted: true},
			biz.ClientMeta{IP: netip.MustParseAddr("2001:db8::1"), UserAgent: "浏览器", Trusted: true},
		},
		{
			"可信但 IP 非法按不可信处理", &grpcx.ClientInfo{IP: "not-an-ip", UserAgent: "x", Trusted: true},
			biz.ClientMeta{Peer: "not-an-ip"},
		},
		{
			"不可信只保留对端地址", &grpcx.ClientInfo{IP: "10.0.0.9", UserAgent: "ignored"},
			biz.ClientMeta{Peer: "10.0.0.9"},
		},
	}
	for _, c := range cases {
		ctx := context.Background()
		if c.ci != nil {
			ctx = grpcx.WithClientInfo(ctx, *c.ci)
		}
		assert.Equal(t, c.want, authClientMeta(ctx), c.name)
	}
}

// authSvcEnv 是 AuthService 转换测试的依赖（只登记到达口令校验或新口令策略校验为止的调用）。验证码模式固定为
// ALWAYS，使验证码字段一定被传给 LoginStateStore.VerifyCaptcha。
type authSvcEnv struct {
	tx       *mock.MockTransactor
	tenants  *mock.MockTenantReader
	policies *mock.MockPolicyReader
	users    *mock.MockUserRepo
	hasher   *mock.MockPasswordHasher
	weak     *mock.MockWeakPasswordChecker
	limiter  *mock.MockAuthLimiter
	state    *mock.MockLoginStateStore
	caps     *mock.MockCaptchaFactory
	codec    *mock.MockRefreshTokenCodec
	bounds   biz.PolicyBounds
	svc      *AuthService
}

// authSvcDummyHash 是转换测试的假哈希（未知用户校验口令时使用）。
const authSvcDummyHash = "dummy-hash"

func newAuthSvcEnv(t *testing.T) *authSvcEnv {
	ctrl := gomock.NewController(t)
	e := &authSvcEnv{
		tx: mock.NewMockTransactor(ctrl), tenants: mock.NewMockTenantReader(ctrl),
		policies: mock.NewMockPolicyReader(ctrl), users: mock.NewMockUserRepo(ctrl),
		hasher: mock.NewMockPasswordHasher(ctrl), weak: mock.NewMockWeakPasswordChecker(ctrl),
		limiter: mock.NewMockAuthLimiter(ctrl), state: mock.NewMockLoginStateStore(ctrl),
		caps: mock.NewMockCaptchaFactory(ctrl), codec: mock.NewMockRefreshTokenCodec(ctrl),
		bounds: biz.DefaultPolicyBounds(),
	}
	e.bounds.Defaults.Captcha.Mode = biz.CaptchaAlways
	e.svc = NewAuthService(biz.NewAuthUsecase(biz.AuthDeps{
		Tx: e.tx, Tenants: e.tenants, Policies: e.policies, Bounds: e.bounds, Users: e.users,
		Passwords: biz.NewPasswords(e.hasher, e.weak), DummyHash: authSvcDummyHash,
		Limiter: e.limiter, LoginState: e.state, Captchas: e.caps, CaptchaTTL: time.Minute, RefreshTokens: e.codec,
		Clock: clock.NewFake(time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)),
	}))
	return e
}

func TestAuthServiceGenerateCaptcha(t *testing.T) {
	t.Parallel()
	e := newAuthSvcEnv(t)
	ctx := grpcx.WithClientInfo(t.Context(), grpcx.ClientInfo{IP: "203.0.113.7", Trusted: true})
	e.limiter.EXPECT().AllowCaptcha(gomock.Any(), netip.MustParseAddr("203.0.113.7")).Return(nil)
	e.caps.EXPECT().New().Return(biz.Captcha{ID: "c1", Answer: "ABCDE", ContentType: "image/png", Image: []byte{1}}, nil)
	e.state.EXPECT().SaveCaptcha(gomock.Any(), "c1", "ABCDE", time.Minute).Return(nil)
	resp, err := e.svc.GenerateCaptcha(ctx, &iamv1.GenerateCaptchaRequest{})
	require.NoError(t, err)
	assert.Equal(t, "c1", resp.GetCaptchaId())
	assert.Equal(t, []byte{1}, resp.GetImage())
	assert.Equal(t, "image/png", resp.GetImageContentType())
	assert.Equal(t, time.Date(2026, 11, 25, 8, 1, 0, 0, time.UTC), resp.GetExpireTime().AsTime())

	e.limiter.EXPECT().AllowUntrusted(gomock.Any(), "").Return(errorx.Unavailable("X", "x"))
	_, err = e.svc.GenerateCaptcha(t.Context(), &iamv1.GenerateCaptchaRequest{})
	assert.Equal(t, "X", errorx.ReasonOf(err), "错误透传")
}

func TestAuthServiceLoginConvert(t *testing.T) {
	t.Parallel()
	limited := errorx.ResourceExhausted(errorx.ReasonRateLimited, "x")
	ctx := grpcx.WithClientInfo(t.Context(), grpcx.ClientInfo{IP: "203.0.113.7", Trusted: true})
	subject := biz.LoginSubject{TenantCode: "acme", Username: "alice"}

	e := newAuthSvcEnv(t)
	e.limiter.EXPECT().AllowLoginIP(gomock.Any(), netip.MustParseAddr("203.0.113.7")).Return(nil)
	e.tenants.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.limiter.EXPECT().AllowLoginUser(gomock.Any(), subject).Return(limited)
	_, err := e.svc.Login(ctx, &iamv1.LoginRequest{Tenant: "acme", Username: " Alice ", Password: "p"})
	assert.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))

	e = newAuthSvcEnv(t)
	e.limiter.EXPECT().AllowUntrusted(gomock.Any(), "").Return(nil)
	e.tenants.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.limiter.EXPECT().AllowLoginUser(gomock.Any(), subject).Return(limited)
	_, err = e.svc.ChangeExpiredPassword(t.Context(), &iamv1.ChangeExpiredPasswordRequest{
		Tenant: "acme", Username: "ALICE", Password: "p", NewPassword: "N3w-Secret-Kiwi!",
	})
	assert.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))
}

// TestAuthServiceLoginFieldMapping 断言 Login 把口令与验证码字段分别传到口令校验与验证码校验（取值互不相同，
// 写反或错传都会因参数不匹配而失败）：未知租户、快照为空，口令校验假哈希失败后返回 LOGIN_FAILED。
func TestAuthServiceLoginFieldMapping(t *testing.T) {
	t.Parallel()
	ip := netip.MustParseAddr("203.0.113.7")
	ctx := grpcx.WithClientInfo(t.Context(), grpcx.ClientInfo{IP: ip.String(), Trusted: true})
	subject := biz.LoginSubject{TenantCode: "acme", Username: "alice"}

	e := newAuthSvcEnv(t)
	e.limiter.EXPECT().AllowLoginIP(gomock.Any(), ip).Return(nil)
	e.tenants.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.limiter.EXPECT().AllowLoginUser(gomock.Any(), subject).Return(nil)
	e.state.EXPECT().LockedUntil(gomock.Any(), subject).Return(time.Time{}, false, nil)
	e.tx.EXPECT().InSnapshot(gomock.Any(), uuid.Nil, gomock.Any()).Return(nil)
	e.state.EXPECT().Failures(gomock.Any(), subject).Return(0, nil)
	e.state.EXPECT().IPFailures(gomock.Any(), ip.String()).Return(0, nil)
	e.state.EXPECT().VerifyCaptcha(gomock.Any(), "cid-login", "answer-login").Return(true, nil)
	e.hasher.EXPECT().Verify(gomock.Any(), "Login-Secret-1", authSvcDummyHash).Return(false, nil)
	e.state.EXPECT().AddFailure(gomock.Any(), subject, e.bounds.Defaults.Lockout.FailureWindow).Return(1, nil)
	e.state.EXPECT().AddIPFailure(gomock.Any(), ip.String()).Return(1, nil)
	e.tx.EXPECT().InTx(gomock.Any(), biz.PlatformTenantID, gomock.Any()).Return(nil)

	_, err := e.svc.Login(ctx, &iamv1.LoginRequest{
		Tenant: "acme", Username: "alice", Password: "Login-Secret-1",
		CaptchaId: "cid-login", CaptchaAnswer: "answer-login",
	})
	assert.Equal(t, errorx.ReasonOf(biz.ErrLoginFailed), errorx.ReasonOf(err))
}

// TestAuthServiceChangeExpiredPasswordFieldMapping 断言 ChangeExpiredPassword 把原口令、验证码与新口令分别传到口令
// 校验、验证码校验与新口令策略校验：新口令命中弱口令表，返回 PASSWORD_POLICY_VIOLATED。
func TestAuthServiceChangeExpiredPasswordFieldMapping(t *testing.T) {
	t.Parallel()
	tenant := &biz.Tenant{
		ID: uuid.MustParse("01900000-0000-7000-8000-000000000001"), Code: "acme", State: biz.TenantActive,
	}
	user := &biz.User{
		ID: uuid.MustParse("01900000-0000-7000-8000-000000000002"), TenantID: tenant.ID, Username: "alice",
		State: biz.UserActive, PasswordHash: "user-hash", PasswordChangeRequired: true,
	}
	subject := biz.LoginSubject{TenantID: tenant.ID, TenantCode: "acme", Username: "alice"}

	e := newAuthSvcEnv(t)
	stored := e.bounds.Defaults
	e.limiter.EXPECT().AllowUntrusted(gomock.Any(), "").Return(nil)
	e.tenants.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(tenant, nil)
	e.limiter.EXPECT().AllowLoginUser(gomock.Any(), subject).Return(nil)
	e.state.EXPECT().LockedUntil(gomock.Any(), subject).Return(time.Time{}, false, nil)
	e.tx.EXPECT().InSnapshot(gomock.Any(), tenant.ID, gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error { return fn(ctx) })
	e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenant.ID).Return(&stored, nil)
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenant.ID, "alice", biz.LockNone).Return(user, nil)
	e.state.EXPECT().Failures(gomock.Any(), subject).Return(0, nil)
	e.state.EXPECT().VerifyCaptcha(gomock.Any(), "cid-change", "answer-change").Return(true, nil)
	e.hasher.EXPECT().Verify(gomock.Any(), "Old-Secret-1", "user-hash").Return(true, nil)
	e.weak.EXPECT().IsWeak("N3w-Secret-Kiwi!").Return(true)
	e.tx.EXPECT().InTx(gomock.Any(), tenant.ID, gomock.Any()).Return(nil)

	_, err := e.svc.ChangeExpiredPassword(t.Context(), &iamv1.ChangeExpiredPasswordRequest{
		Tenant: "acme", Username: "alice", Password: "Old-Secret-1", NewPassword: "N3w-Secret-Kiwi!",
		CaptchaId: "cid-change", CaptchaAnswer: "answer-change",
	})
	assert.Equal(t, errorx.ReasonOf(biz.ErrPasswordPolicy), errorx.ReasonOf(err))
}

// TestAuthServiceRefreshTokenConvert 断言 RefreshToken 把令牌文本原样交给解码、按请求来源限流，并透传错误。
func TestAuthServiceRefreshTokenConvert(t *testing.T) {
	t.Parallel()
	e := newAuthSvcEnv(t)
	ctx := grpcx.WithClientInfo(t.Context(), grpcx.ClientInfo{IP: "10.0.0.9"})
	e.limiter.EXPECT().AllowUntrusted(gomock.Any(), "10.0.0.9").Return(nil)
	e.codec.EXPECT().Decode("rt1.k1.raw").Return(biz.RefreshToken{}, biz.ErrRefreshTokenInvalid)
	resp, err := e.svc.RefreshToken(ctx, &iamv1.RefreshTokenRequest{RefreshToken: "rt1.k1.raw"})
	assert.Nil(t, resp)
	assert.Equal(t, errorx.ReasonOf(biz.ErrRefreshTokenInvalid), errorx.ReasonOf(err))

	// 可信来源不按「未知来源」限流。
	ctx = grpcx.WithClientInfo(t.Context(), grpcx.ClientInfo{IP: "203.0.113.7", Trusted: true})
	e.codec.EXPECT().Decode("rt1.k1.other").Return(biz.RefreshToken{}, biz.ErrRefreshTokenInvalid)
	_, err = e.svc.RefreshToken(ctx, &iamv1.RefreshTokenRequest{RefreshToken: "rt1.k1.other"})
	assert.Equal(t, errorx.ReasonOf(biz.ErrRefreshTokenInvalid), errorx.ReasonOf(err))
}

// TestAuthServiceLogout 断言 Logout 取调用主体的会话：没有主体与没有会话的错误透传；成功返回空响应。
func TestAuthServiceLogout(t *testing.T) {
	t.Parallel()
	e := newAuthSvcEnv(t)
	_, err := e.svc.Logout(t.Context(), &iamv1.LogoutRequest{})
	assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))

	tid, uid := uuid.MustParse("01900000-0000-7000-8000-000000000001"), uuid.MustParse("01900000-0000-7000-8000-000000000002")
	p := &principal.Principal{Type: principal.TypeUser, ID: uid.String(), TenantID: tid.String()}
	_, err = e.svc.Logout(principal.WithPrincipal(t.Context(), p), &iamv1.LogoutRequest{})
	assert.Equal(t, errorx.ReasonOf(biz.ErrSessionNotFound), errorx.ReasonOf(err))

	p.SessionID = "01900000-0000-7000-8000-000000000003"
	e.tx.EXPECT().InTx(gomock.Any(), tid, gomock.Any()).Return(nil)
	resp, err := e.svc.Logout(principal.WithPrincipal(t.Context(), p), &iamv1.LogoutRequest{})
	require.NoError(t, err)
	assert.NotNil(t, resp)
}

// TestAuthRequestsValidate 断言 Login / ChangeExpiredPassword 的 protovalidate 规则：缺登录名或口令被拒，租户编码为空通过。
func TestAuthRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	cases := []struct {
		name string
		msg  proto.Message
		ok   bool
	}{
		{"租户为空通过", &iamv1.LoginRequest{Username: "alice", Password: "p"}, true},
		{"带租户与验证码通过", &iamv1.LoginRequest{
			Tenant: "acme", Username: "alice", Password: "p", CaptchaId: "c", CaptchaAnswer: "x",
		}, true},
		{"缺登录名", &iamv1.LoginRequest{Password: "p"}, false},
		{"缺口令", &iamv1.LoginRequest{Username: "alice"}, false},
		{"租户编码格式非法", &iamv1.LoginRequest{Tenant: "ACME", Username: "alice", Password: "p"}, false},
		{"过期改密租户为空通过", &iamv1.ChangeExpiredPasswordRequest{
			Username: "alice", Password: "p", NewPassword: "N3w-Secret-Kiwi!",
		}, true},
		{"过期改密新口令过短", &iamv1.ChangeExpiredPasswordRequest{
			Username: "alice", Password: "p", NewPassword: "short",
		}, false},
		{"刷新令牌为空", &iamv1.RefreshTokenRequest{}, false},
		{"刷新令牌超长", &iamv1.RefreshTokenRequest{RefreshToken: strings.Repeat("a", 513)}, false},
		{"刷新令牌长度上限通过", &iamv1.RefreshTokenRequest{RefreshToken: strings.Repeat("a", 512)}, true},
	}
	for _, c := range cases {
		assert.Equal(t, c.ok, v.Validate(c.msg) == nil, c.name)
	}
}
