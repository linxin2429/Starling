//go:build integration

package server

import (
	"bytes"
	"context"
	"image/png"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/pkg/ratelimit"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// authITWrongPassword 是错误口令。
const authITWrongPassword = "Wrong-Passw0rd!x"

// authITRandom 返回 n 个随机的小写十六进制字符。
func authITRandom(n int) string { return strings.ReplaceAll(uuid.NewString(), "-", "")[:n] }

// TestAuthSecurity 覆盖第 9.3 节的安全用例（共用一个实例；每个用例使用独立的租户、用户与来源 IP）。
func TestAuthSecurity(t *testing.T) {
	e := authITServer(t, nil)
	t.Run("用户枚举：错误、日志与耗时一致", func(t *testing.T) { authITEnumeration(t, e) })
	t.Run("锁定对不存在的登录名与租户编码生效", func(t *testing.T) { authITLockout(t, e) })
	t.Run("锁标记丢失而库内仍锁定", func(t *testing.T) { authITDBLockWithoutMarker(t, e) })
	t.Run("break-glass 解锁", func(t *testing.T) { authITBreakGlass(t, e) })
	t.Run("登录 IP 白名单", func(t *testing.T) { authITAllowlist(t, e) })
	t.Run("ChangeExpiredPassword 不是旁路", func(t *testing.T) { authITChangeExpiredNotBypass(t, e) })
	t.Run("验证码", func(t *testing.T) { authITCaptcha(t, e) })
}

// authITEnumeration：租户编码不存在、用户不存在、口令错误三者的 code、reason、message、metadata 完全相同，各写一条登录日志
// （租户不存在的写平台租户并记 attempted_tenant_code）；三组各 15 次交错执行（每次新的可信 IP 与新的失败主体，
// 不触发验证码与限流），中位耗时两两相对差 < 10%。
func authITEnumeration(t *testing.T, e *testEnv) {
	const rounds = 15
	f := newAuthITFixture(t, e, "", nil)
	users := make([]string, rounds+1)
	for i := range users {
		users[i] = "enum" + strconv.Itoa(i)
		f.user(t, users[i], nil)
	}
	type attempt func(i int) (string, error)
	groups := map[string]attempt{
		"租户不存在": func(int) (string, error) {
			code := "x" + authITRandom(12)
			_, err := f.auth.Login(authITCtx(t, e, authITNewIP()), &iamv1.LoginRequest{
				Tenant: code, Username: "u" + authITRandom(8), Password: authITWrongPassword,
			})
			return code, err
		},
		"用户不存在": func(int) (string, error) {
			name := "n" + authITRandom(8)
			_, err := f.login(authITCtx(t, e, authITNewIP()), name, authITWrongPassword)
			return name, err
		},
		"口令错误": func(i int) (string, error) {
			_, err := f.login(authITCtx(t, e, authITNewIP()), users[i], authITWrongPassword)
			return users[i], err
		},
	}
	names := []string{"租户不存在", "用户不存在", "口令错误"}
	// 预热（连接池、语句缓存），不计入耗时。
	for _, n := range names {
		_, err := groups[n](rounds)
		require.Error(t, err)
	}
	durations := map[string][]time.Duration{}
	var first *errorx.Error
	for i := range rounds {
		for _, n := range names {
			start := time.Now()
			key, err := groups[n](i)
			durations[n] = append(durations[n], time.Since(start))
			got := authITErr(err)
			if first == nil {
				first = got
			}
			assert.Equal(t, errorx.CodeUnauthenticated, got.Code(), n)
			assert.Equal(t, first.Reason(), got.Reason(), n)
			assert.Equal(t, first.Message(), got.Message(), n)
			assert.Equal(t, first.Metadata(), got.Metadata(), n)
			if n == "租户不存在" {
				logs := authITLogs(t, e, biz.PlatformTenantID, "attempted_tenant_code = ?", key)
				require.Len(t, logs, 1, n)
				assert.Equal(t, "bad_credentials", logs[0].FailureReason)
				continue
			}
			logs := authITLogs(t, e, f.tenant, "username = ?", key)
			require.Len(t, logs, 1, n)
			assert.Equal(t, "bad_credentials", logs[0].FailureReason)
			assert.Nil(t, logs[0].AttemptedTenantCode)
		}
	}
	assert.Equal(t, "LOGIN_FAILED", first.Reason())
	medians := make([]time.Duration, len(names))
	for i, n := range names {
		d := slices.Clone(durations[n])
		slices.Sort(d)
		medians[i] = d[len(d)/2]
	}
	for i := range medians {
		for j := i + 1; j < len(medians); j++ {
			a, b := float64(medians[i]), float64(medians[j])
			diff := max(a, b) - min(a, b)
			assert.Less(t, diff/max(a, b), 0.10, "%s %v 与 %s %v 的中位耗时相差过大",
				names[i], medians[i], names[j], medians[j])
		}
	}
}

// authITLockout：存在的登录名、不存在的登录名、不存在的租户编码各用一个独立 IP，前 3 次不带验证码、第 4、5 次使用预置验证码，
// 第 5 次失败后三者都返回 ACCOUNT_LOCKED（retry_after_seconds 相同量级）；存在的用户库内锁定且计数为 0。锁定到期后
// （删除 lk 键、把 locked_until 改到过去、换新 IP）再输错一次都返回 LOGIN_FAILED。
func authITLockout(t *testing.T, e *testEnv) {
	f := newAuthITFixture(t, e, "", nil)
	uid := f.user(t, "victim", nil)
	ghostCode := "g" + authITRandom(12)
	type subject struct {
		name, code, username string
		sub                  biz.LoginSubject
	}
	subjects := []subject{
		{"存在的登录名", f.code, "victim", f.subject("victim")},
		{"不存在的登录名", f.code, "ghost", f.subject("ghost")},
		{"不存在的租户编码", ghostCode, "victim", biz.LoginSubject{TenantCode: ghostCode, Username: "victim"}},
	}
	call := func(ctx context.Context, s subject, password string, captcha bool) error {
		req := &iamv1.LoginRequest{Tenant: s.code, Username: s.username, Password: password}
		if captcha {
			req.CaptchaId, req.CaptchaAnswer = f.captcha(ctx, t)
		}
		_, err := f.auth.Login(ctx, req)
		return err
	}
	for _, s := range subjects {
		ctx := authITCtx(t, e, authITNewIP())
		for i := range 5 {
			err := call(ctx, s, authITWrongPassword, i >= 3)
			require.Equal(t, "LOGIN_FAILED", authITErr(err).Reason(), "%s 第 %d 次", s.name, i+1)
		}
		err := call(ctx, s, authITPassword, true)
		got := authITErr(err)
		require.Equal(t, "ACCOUNT_LOCKED", got.Reason(), s.name)
		secs, perr := strconv.Atoi(got.Metadata()["retry_after_seconds"])
		require.NoError(t, perr)
		assert.InDelta(t, 900, secs, 60, s.name)
	}
	assert.Equal(t, int64(0), cmdITScalar[int64](t, e.db, f.tenant,
		"SELECT failed_login_count FROM iam_user WHERE id = ? AND locked_until > now()", uid))

	f.exec(t, "UPDATE iam_user SET locked_until = now() - interval '1 minute' WHERE id = ?", uid)
	for _, s := range subjects {
		require.NoError(t, f.ls.Unlock(context.Background(), s.sub))
		err := call(authITCtx(t, e, authITNewIP()), s, authITWrongPassword, false)
		assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason(), s.name)
	}
}

// authITDBLockWithoutMarker：删除 lk 键而库内仍锁定时，正确口令与错误口令都返回 LOGIN_FAILED、不签发令牌；连续尝试时
// 与不存在的登录名得到相同的响应序列（CAPTCHA_REQUIRED 与 ACCOUNT_LOCKED 出现在相同的尝试次数）；
// iot_iam_login_db_locked_total 增加。
func authITDBLockWithoutMarker(t *testing.T, e *testEnv) {
	f := newAuthITFixture(t, e, "", nil)
	uid := f.user(t, "dbl", nil)
	f.users.lock(t, uid)
	before := authITMetric(t, e, "iot_iam_login_db_locked_total")
	for _, pw := range []string{authITPassword, authITWrongPassword} {
		tokens, err := f.login(authITCtx(t, e, authITNewIP()), "dbl", pw)
		assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason(), pw)
		assert.Nil(t, tokens)
	}
	assert.InDelta(t, before+2, authITMetric(t, e, "iot_iam_login_db_locked_total"), 0)
	assert.Equal(t, int64(0), cmdITScalar[int64](t, e.db, f.tenant,
		"SELECT count(*) FROM session WHERE user_id = ?", uid))

	// 对称性：库内锁定（无 lk）的登录名用正确口令、不存在的登录名，各从一个新 IP 连续尝试 max_failures + 1 次
	// （要求验证码时带验证码重试），两者的响应序列相同：Valkey 侧照常计数，验证码与锁标记的出现时机不泄露登录名是否存在。
	sym := f.user(t, "dbs", nil)
	f.users.lock(t, sym)
	seq := func(username string) []string {
		ctx := authITCtx(t, e, authITNewIP())
		var out []string
		for range 6 {
			_, err := f.login(ctx, username, authITPassword)
			out = append(out, authITErr(err).Reason())
			if authITErr(err).Reason() == "CAPTCHA_REQUIRED" {
				_, err = f.loginCaptcha(ctx, t, username, authITPassword)
				out = append(out, authITErr(err).Reason())
			}
		}
		return out
	}
	existing, missing := seq("dbs"), seq("dbs-ghost")
	assert.Equal(t, []string{
		"LOGIN_FAILED", "LOGIN_FAILED", "LOGIN_FAILED", "CAPTCHA_REQUIRED", "LOGIN_FAILED",
		"CAPTCHA_REQUIRED", "LOGIN_FAILED", "ACCOUNT_LOCKED",
	}, existing)
	assert.Equal(t, missing, existing, "库内锁定的登录名与不存在的登录名响应序列相同")
}

// authITBreakGlass：锁定（库内与 lk）后经 UnlockUser（RPC）与 iam user unlock（运维子命令）各解锁一次，随后正确口令立即登录成功。
func authITBreakGlass(t *testing.T, e *testEnv) {
	f := newAuthITFixture(t, e, "", nil)
	f.users.templateRole(t, biz.TemplateTenantSecurityAdmin)
	uid := f.user(t, "bg", nil)
	lock := func() {
		f.users.lock(t, uid)
		require.NoError(t, f.ls.Lock(context.Background(), f.subject("bg"), time.Now().Add(10*time.Minute)))
		_, err := f.login(authITCtx(t, e, authITNewIP()), "bg", authITPassword)
		require.Equal(t, "ACCOUNT_LOCKED", authITErr(err).Reason())
	}

	lock()
	_, err := iamv1.NewUserServiceClient(e.conn).UnlockUser(
		roleITToken(t, e, principal.TypeUser, f.tenant, biz.TemplateTenantSecurityAdmin),
		&iamv1.UnlockUserRequest{Name: "users/" + uid.String()})
	require.NoError(t, err)
	_, err = f.login(authITCtx(t, e, authITNewIP()), "bg", authITPassword)
	require.NoError(t, err, "UnlockUser 后立即可登录")

	lock()
	_, err = runIAM(t, staticLoader(*e.cfg), "user", "unlock", "--tenant", f.code, "--username", "bg")
	require.NoError(t, err)
	_, err = f.login(authITCtx(t, e, authITNewIP()), "bg", authITPassword)
	require.NoError(t, err, "iam user unlock 后立即可登录")
}

// authITAllowlist：租户白名单 192.0.2.0/24 时可信 IP 在内成功、在外拒绝；无令牌或 device 令牌伪造 x-iot-client-ip 被拒；
// 白名单含 127.0.0.0/8（对端地址）且无令牌同样被拒（集群内直连不能绕过）。
func authITAllowlist(t *testing.T, e *testEnv) {
	f := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) {
		p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	})
	const username = "wl"
	f.user(t, username, nil)
	forged := func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderClientIP, "192.0.2.10")
	}
	_, err := f.login(authITCtx(t, e, "192.0.2.10"), username, authITPassword)
	require.NoError(t, err, "可信 IP 在白名单内")
	cases := []struct {
		name string
		ctx  context.Context
	}{
		{"可信 IP 在白名单外", authITCtx(t, e, "203.0.113.5")},
		{"无令牌伪造客户端 IP", forged(context.Background())},
		{"device 令牌伪造客户端 IP", forged(withToken(e.device.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "device",
		})))},
	}
	for _, c := range cases {
		_, err := f.login(c.ctx, username, authITPassword)
		assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason(), c.name)
	}
	f.setPolicy(t, func(p *biz.SecurityPolicy) {
		p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}
	})
	_, err = f.login(context.Background(), username, authITPassword)
	assert.Equal(t, "LOGIN_IP_DENIED", authITErr(err).Reason(), "对端地址不参与白名单")
}

// authITChangeExpiredNotBypass：口令未过期的用户 → LOGIN_FAILED；白名单外 → LOGIN_IP_DENIED；锁定中（lk）→ ACCOUNT_LOCKED；
// 库内锁定 → LOGIN_FAILED。
func authITChangeExpiredNotBypass(t *testing.T, e *testEnv) {
	f := newAuthITFixture(t, e, "", nil)
	expired := func(u *biz.User) { u.PasswordChangeRequired = true }
	f.user(t, "fresh", nil)
	f.user(t, "lkx", expired)
	dbx := f.user(t, "dbx", expired)
	f.users.lock(t, dbx)
	require.NoError(t, f.ls.Lock(context.Background(), f.subject("lkx"), time.Now().Add(10*time.Minute)))
	allow := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) {
		p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	})
	allow.user(t, "wx", expired)

	change := func(fx *authITFixture, username string) error {
		_, err := fx.auth.ChangeExpiredPassword(authITCtx(t, e, authITNewIP()), &iamv1.ChangeExpiredPasswordRequest{
			Tenant: fx.code, Username: username, Password: authITPassword, NewPassword: "N3w-Secret-Kiwi!",
		})
		return err
	}
	cases := []struct {
		name     string
		fx       *authITFixture
		username string
		reason   string
	}{
		{"口令未过期", f, "fresh", "LOGIN_FAILED"},
		{"白名单外", allow, "wx", "LOGIN_IP_DENIED"},
		{"锁标记", f, "lkx", "ACCOUNT_LOCKED"},
		{"库内锁定", f, "dbx", "LOGIN_FAILED"},
	}
	for _, c := range cases {
		assert.Equal(t, c.reason, authITErr(change(c.fx, c.username)).Reason(), c.name)
	}
	assert.Equal(t, int64(0), cmdITScalar[int64](t, e.db, f.tenant, "SELECT count(*) FROM session"))
}

// authITCaptcha：GenerateCaptcha 返回可解码的 PNG；CAPTCHA_REQUIRED 不计入失败次数；同一 captcha_id 第二次使用 → CAPTCHA_INVALID。
func authITCaptcha(t *testing.T, e *testEnv) {
	f := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaAlways })
	uid := f.user(t, "cap", nil)
	ctx := authITCtx(t, e, authITNewIP())

	resp, err := f.auth.GenerateCaptcha(ctx, &iamv1.GenerateCaptchaRequest{})
	require.NoError(t, err)
	img, err := png.Decode(bytes.NewReader(resp.GetImage()))
	require.NoError(t, err)
	assert.Equal(t, 160, img.Bounds().Dx())
	assert.Equal(t, "image/png", resp.GetImageContentType())
	assert.Len(t, resp.GetCaptchaId(), 32)
	assert.WithinDuration(t, time.Now().Add(e.cfg.Captcha.TTL), resp.GetExpireTime().AsTime(), 10*time.Second)

	for range 3 {
		_, err := f.login(ctx, "cap", authITWrongPassword)
		assert.Equal(t, "CAPTCHA_REQUIRED", authITErr(err).Reason())
	}
	n, err := f.ls.Failures(ctx, f.subject("cap"))
	require.NoError(t, err)
	assert.Zero(t, n, "CAPTCHA_REQUIRED 不计入失败次数")
	assert.Equal(t, int64(0), cmdITScalar[int64](t, e.db, f.tenant,
		"SELECT failed_login_count FROM iam_user WHERE id = ?", uid))

	id, answer := f.captcha(ctx, t)
	req := &iamv1.LoginRequest{
		Tenant: f.code, Username: "cap", Password: authITPassword, CaptchaId: id, CaptchaAnswer: strings.ToUpper(answer),
	}
	_, err = f.auth.Login(ctx, req)
	require.NoError(t, err, "答案大小写不敏感")
	_, err = f.auth.Login(ctx, req)
	assert.Equal(t, "CAPTCHA_INVALID", authITErr(err).Reason(), "验证码一次性")
}

// TestAuthUntrustedRateLimit 覆盖未知来源限流：untrusted_limit 保持默认 5 次 / 分钟，无令牌的第 6 次请求返回 RATE_LIMITED
// （带 retry_after_ms），且不写登录日志。
func TestAuthUntrustedRateLimit(t *testing.T) {
	e := authITServer(t, func(c *conf.Config) { c.Login.UntrustedLimit = ratelimit.PerMinute(5) })
	f := newAuthITFixture(t, e, "", nil)
	for i := range 5 {
		_, err := f.login(context.Background(), "nobody", authITWrongPassword)
		require.NotEqual(t, errorx.ReasonRateLimited, authITErr(err).Reason(), "第 %d 次", i+1)
	}
	logs := len(authITLogs(t, e, f.tenant, ""))
	_, err := f.login(context.Background(), "nobody", authITWrongPassword)
	got := authITErr(err)
	require.Equal(t, errorx.ReasonRateLimited, got.Reason())
	assert.NotEmpty(t, got.Metadata()["retry_after_ms"])
	assert.Len(t, authITLogs(t, e, f.tenant, ""), logs, "限流拒绝不写登录日志")
}
