package data

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/pkg/testutil/redistest"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

type authLimitEnv struct {
	limiter   *AuthLimiter
	ls        *LoginState
	mr        *miniredis.Miniredis
	reg       *prometheus.Registry
	fallbacks *atomic.Int32
}

func newAuthLimitEnv(t *testing.T, limits AuthLimits, divisor int) *authLimitEnv {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	t.Cleanup(func() { _ = rdb.Close() })
	clk := clock.NewFake(time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC))
	ls := NewLoginState(rdb, []byte("key-hash-key-0123456789abcdef0123"), []byte("captcha-key-0123456789abcdef01234"), clk)
	reg := prometheus.NewRegistry()
	m, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	var n atomic.Int32
	l := NewAuthLimiter(rdb, ls, limits, divisor, 1000, clk, m, func() { n.Add(1) })
	return &authLimitEnv{limiter: l, ls: ls, mr: mr, reg: reg, fallbacks: &n}
}

func authTestLimits(rate int) AuthLimits {
	l := ratelimit.PerMinute(rate)
	return AuthLimits{LoginIP: l, LoginUser: l, Untrusted: l, Captcha: l, Refresh: l}
}

// withoutDegradation 放宽单次 Valkey 判定的上限。该上限按真实时间计算，机器繁忙时一次超时就会改由进程内计数，
// 使核对键与计数的用例多放行一次。超时与降级由 TestAuthLimiterDegraded 和 TestAuthValkeyCallTimeout 覆盖。
func (e *authLimitEnv) withoutDegradation() *authLimitEnv {
	e.limiter.valkey.timeout = time.Minute
	return e
}

func requireAuthRateLimited(t *testing.T, err error, msg string) {
	t.Helper()
	require.Error(t, err, msg)
	assert.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err), msg)
	assert.NotEmpty(t, errorx.From(err).Metadata()["retry_after_ms"], msg)
}

func TestAuthLimiterKeys(t *testing.T) {
	t.Parallel()
	e := newAuthLimitEnv(t, authTestLimits(10), 5).withoutDegradation()
	ctx := t.Context()
	ip := netip.MustParseAddr("192.0.2.10")
	subject := biz.LoginSubject{TenantID: testTenant, TenantCode: "acme", Username: "alice"}
	sid := idgen.New()

	require.NoError(t, e.limiter.AllowUntrusted(ctx, "203.0.113.7"))
	require.NoError(t, e.limiter.AllowUntrusted(ctx, ""))
	require.NoError(t, e.limiter.AllowLoginIP(ctx, ip))
	require.NoError(t, e.limiter.AllowLoginUser(ctx, subject))
	require.NoError(t, e.limiter.AllowCaptcha(ctx, ip))
	require.NoError(t, e.limiter.AllowRefresh(ctx, sid))

	want := []string{
		"iot:rl:iam:login:untrusted:" + e.ls.hash("ip", "203.0.113.7"),
		"iot:rl:iam:login:untrusted:" + e.ls.hash("ip", "unknown"),
		"iot:rl:iam:login:ip:" + e.ls.hash("ip", "192.0.2.10"),
		"iot:rl:iam:login:user:" + idgen.Compact(testTenant) + ":" + e.ls.hash("username", "alice"),
		"iot:rl:iam:captcha:ip:" + e.ls.hash("ip", "192.0.2.10"),
		"iot:rl:iam:refresh:session:" + idgen.Compact(sid),
	}
	assert.ElementsMatch(t, want, e.mr.Keys())
	for _, k := range e.mr.Keys() {
		for _, plain := range []string{"192.0.2.10", "203.0.113.7", "alice", "acme", "unknown"} {
			assert.NotContains(t, k, plain, "键中不出现明文")
		}
	}
	// 未知租户的登录名维度按编码的 HMAC 作为租户键（与存在的租户对称）。
	require.NoError(t, e.limiter.AllowLoginUser(ctx, biz.LoginSubject{TenantCode: "ghost", Username: "alice"}))
	assert.Contains(t, e.mr.Keys(),
		"iot:rl:iam:login:user:"+e.ls.hash("tenant-code", "ghost")+":"+e.ls.hash("username", "alice"))
	assert.Zero(t, e.fallbacks.Load())
}

func TestAuthLimiterExceeded(t *testing.T) {
	t.Parallel()
	e := newAuthLimitEnv(t, authTestLimits(3), 5).withoutDegradation()
	ctx := t.Context()
	ip := netip.MustParseAddr("192.0.2.10")
	subject := biz.LoginSubject{TenantID: testTenant, Username: "alice"}
	sid := idgen.New()
	for name, call := range map[string]func() error{
		"untrusted":  func() error { return e.limiter.AllowUntrusted(ctx, "203.0.113.7") },
		"login ip":   func() error { return e.limiter.AllowLoginIP(ctx, ip) },
		"login user": func() error { return e.limiter.AllowLoginUser(ctx, subject) },
		"captcha":    func() error { return e.limiter.AllowCaptcha(ctx, ip) },
		"refresh":    func() error { return e.limiter.AllowRefresh(ctx, sid) },
	} {
		for i := range 3 {
			require.NoError(t, call(), "%s 第 %d 次", name, i+1)
		}
		requireAuthRateLimited(t, call(), name)
	}
	// 不同的键互不影响。
	require.NoError(t, e.limiter.AllowLoginIP(ctx, netip.MustParseAddr("192.0.2.11")))
	require.NoError(t, e.limiter.AllowRefresh(ctx, idgen.New()))
	expected := `
# HELP iot_ratelimit_requests_total 限流判定次数，limiter 为限流器名称（低基数，如 api_tenant），result 为 allowed / limited / error。
# TYPE iot_ratelimit_requests_total counter
iot_ratelimit_requests_total{limiter="iam_auth",result="allowed"} 17
iot_ratelimit_requests_total{limiter="iam_auth",result="limited"} 5
`
	require.NoError(t, testutil.GatherAndCompare(e.reg, strings.NewReader(expected), "iot_ratelimit_requests_total"),
		"限流指标（limiter = iam_auth）")
}

func TestAuthLimiterDegraded(t *testing.T) {
	t.Parallel()
	limits := authTestLimits(10)
	limits.LoginIP = ratelimit.PerMinute(30)
	e := newAuthLimitEnv(t, limits, 5)
	ctx := t.Context()
	redistest.Disconnect(e.mr)

	ip := netip.MustParseAddr("192.0.2.10")
	for i := range 6 {
		require.NoError(t, e.limiter.AllowLoginIP(ctx, ip), "降级后第 %d 次", i+1)
	}
	requireAuthRateLimited(t, e.limiter.AllowLoginIP(ctx, ip), "30/分钟 ÷ 5 → 第 7 次被拒")
	assert.Equal(t, int32(7), e.fallbacks.Load(), "每次降级都调用 onFallback")

	// 10/分钟 ÷ 5 = 2；限额小于除数时至少为 1（Rate 与 Burst 都按整除计算）。
	for range 2 {
		require.NoError(t, e.limiter.AllowRefresh(ctx, testTenant))
	}
	requireAuthRateLimited(t, e.limiter.AllowRefresh(ctx, testTenant), "10 ÷ 5 → 第 3 次被拒")

	tiny := newAuthLimitEnv(t, authTestLimits(3), 5)
	redistest.Disconnect(tiny.mr)
	require.NoError(t, tiny.limiter.AllowCaptcha(ctx, ip))
	requireAuthRateLimited(t, tiny.limiter.AllowCaptcha(ctx, ip), "3 ÷ 5 取 1")

	one := newAuthLimitEnv(t, authTestLimits(2), 1)
	redistest.Disconnect(one.mr)
	require.NoError(t, one.limiter.AllowCaptcha(ctx, ip))
	require.NoError(t, one.limiter.AllowCaptcha(ctx, ip))
	requireAuthRateLimited(t, one.limiter.AllowCaptcha(ctx, ip), "除数 1 时限额不变")
}

func TestAuthLimiterArgumentErrors(t *testing.T) {
	t.Parallel()
	limits := authTestLimits(10)
	limits.Refresh = ratelimit.Limit{}
	e := newAuthLimitEnv(t, limits, 5)
	ctx := t.Context()

	err := e.limiter.AllowRefresh(ctx, testTenant)
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "规则非法")
	assert.Zero(t, e.fallbacks.Load(), "参数错误不降级")

	redistest.Disconnect(e.mr)
	err = e.limiter.AllowRefresh(ctx, testTenant)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "Valkey 不可用时参数错误同样不降级")
	assert.Zero(t, e.fallbacks.Load())

	require.ErrorIs(t, e.limiter.AllowLoginIP(ctx, netip.Addr{}), errAuthLimitIP)
	require.ErrorIs(t, e.limiter.AllowCaptcha(ctx, netip.Addr{}), errAuthLimitIP)
}

// TestAuthValkeyCallTimeout 验证认证路径的单次 Valkey 调用受 authValkeyCallTimeout 约束：go-redis 默认的建连重拨、
// dial_timeout 与命令重试下，Valkey 拒绝连接或不响应时调用仍在上限附近返回不可用，限流降级到进程内。
func TestAuthValkeyCallTimeout(t *testing.T) {
	t.Parallel()
	errRefused := errors.New("connect: connection refused")
	tests := []struct {
		name   string
		dialer func(ctx context.Context, network, addr string) (net.Conn, error)
	}{
		{"拒绝连接", func(context.Context, string, string) (net.Conn, error) { return nil, errRefused }},
		{"不响应", func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}},
	}
	// 上限 250ms；未加上限时拒绝连接约 1.6 秒（每条命令 4 次建连、每次 5 次重拨），不响应达 dial_timeout 5 秒。
	const bound = time.Second
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// 默认 MaxRetries（3）与 DialTimeout（5s），与 iam 生产配置一致。
			rdb := redis.NewClient(&redis.Options{Addr: "valkey.invalid:6379", Dialer: tt.dialer})
			t.Cleanup(func() { _ = rdb.Close() })
			clk := clock.NewFake(time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC))
			ls := NewLoginState(rdb, []byte("key-hash-key-0123456789abcdef0123"),
				[]byte("captcha-key-0123456789abcdef01234"), clk)
			reg := prometheus.NewRegistry()
			m, err := ratelimit.NewMetrics(reg)
			require.NoError(t, err)
			var fallbacks atomic.Int32
			limiter := NewAuthLimiter(rdb, ls, authTestLimits(10), 5, 1000, clk, m, func() { fallbacks.Add(1) })
			ctx := t.Context()
			sub := biz.LoginSubject{TenantID: testTenant, TenantCode: "acme", Username: "alice"}

			ops := map[string]func() error{
				"LockedUntil": func() error { _, _, err := ls.LockedUntil(ctx, sub); return err },
				"Failures":    func() error { _, err := ls.Failures(ctx, sub); return err },
				"AddFailure":  func() error { _, err := ls.AddFailure(ctx, sub, time.Minute); return err },
				"Lock":        func() error { return ls.Lock(ctx, sub, clk.Now().Add(time.Minute)) },
				"SaveCaptcha": func() error { return ls.SaveCaptcha(ctx, "cid", "answer", time.Minute) },
				"VerifyCaptcha": func() error {
					_, err := ls.VerifyCaptcha(ctx, "cid", "answer")
					return err
				},
			}
			for op, call := range ops {
				start := time.Now()
				err := call()
				assert.True(t, biz.IsStateUnavailable(err), "%s：%v", op, err)
				assert.Less(t, time.Since(start), bound, op)
			}

			start := time.Now()
			require.NoError(t, limiter.AllowLoginIP(ctx, netip.MustParseAddr("192.0.2.10")), "降级到进程内后放行")
			assert.Less(t, time.Since(start), bound, "限流")
			assert.Equal(t, int32(1), fallbacks.Load(), "限流降级")
		})
	}
}
