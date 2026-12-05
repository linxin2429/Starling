package biz_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/biz/mock"
)

// rlConfig 为各层取互不相同的阈值，断言能看出选中了哪一层。
var rlConfig = biz.RateLimitConfig{
	IP:                 biz.Limit{Rate: 200, Burst: 400, Period: time.Second},
	AnonymousIP:        biz.Limit{Rate: 60, Burst: 20, Period: time.Minute},
	AnonymousRefreshIP: biz.Limit{Rate: 1200, Burst: 300, Period: time.Minute},
	Tenant:             biz.Limit{Rate: 1000, Burst: 2000, Period: time.Second},
	User:               biz.Limit{Rate: 50, Burst: 100, Period: time.Second},
	AppDefault:         biz.Limit{Rate: 51, Burst: 101, Period: time.Second},
}

// rlCall 是一次限流调用。
type rlCall struct {
	layer biz.RateLimitLayer
	key   string
	limit biz.Limit
}

// recordingLimiter 记录调用，并对 deny 中的层返回超限。
type recordingLimiter struct {
	calls []rlCall
	deny  map[biz.RateLimitLayer]error
}

func (r *recordingLimiter) Allow(_ context.Context, layer biz.RateLimitLayer, key string, limit biz.Limit) error {
	r.calls = append(r.calls, rlCall{layer, key, limit})
	return r.deny[layer]
}

const (
	tenantA   = "0190A6B2-6C1E-7CC0-8000-0000000000AA"
	tenantB   = "0190a6b2-6c1e-7cc0-8000-0000000000bb"
	userA     = "0190a6b2-6c1e-7cc0-8000-0000000000a1"
	tenantA32 = "0190a6b26c1e7cc080000000000000aa"
	tenantB32 = "0190a6b26c1e7cc080000000000000bb"
	userA32   = "0190a6b26c1e7cc080000000000000a1"
)

func TestRateLimitsAllowIPAndAnonymous(t *testing.T) {
	t.Parallel()
	v4 := netip.MustParseAddr("203.0.113.9")
	v6 := netip.MustParseAddr("2001:db8:1:2:3:4:5:6")
	cases := []struct {
		name string
		run  func(l *biz.RateLimits) error
		want rlCall
	}{
		{
			"IP 层 IPv4", func(l *biz.RateLimits) error { return l.AllowIP(context.Background(), v4) },
			rlCall{biz.LayerIP, "ip:203.0.113.9", rlConfig.IP},
		},
		{
			"IP 层 IPv6 聚合到 /64", func(l *biz.RateLimits) error { return l.AllowIP(context.Background(), v6) },
			rlCall{biz.LayerIP, "ip:2001:db8:1:2::/64", rlConfig.IP},
		},
		{
			"IP 层无效地址", func(l *biz.RateLimits) error { return l.AllowIP(context.Background(), netip.Addr{}) },
			rlCall{biz.LayerIP, "ip:unknown", rlConfig.IP},
		},
		{"登录类", func(l *biz.RateLimits) error {
			return l.AllowAnonymous(context.Background(), biz.AnonymousClassLogin, v4)
		}, rlCall{biz.LayerAnonymous, "anon:203.0.113.9", rlConfig.AnonymousIP}},
		{"刷新类单独计数", func(l *biz.RateLimits) error {
			return l.AllowAnonymous(context.Background(), biz.AnonymousClassRefresh, v4)
		}, rlCall{biz.LayerAnonRefresh, "anon_refresh:203.0.113.9", rlConfig.AnonymousRefreshIP}},
		{"未标记类别按登录类", func(l *biz.RateLimits) error {
			return l.AllowAnonymous(context.Background(), biz.AnonymousClassNone, v4)
		}, rlCall{biz.LayerAnonymous, "anon:203.0.113.9", rlConfig.AnonymousIP}},
		{"刷新类的匿名方法映射", func(l *biz.RateLimits) error {
			return l.AllowAnonymous(context.Background(), biz.AnonymousClassOf("/iot.iam.v1.AuthService/RefreshToken"), v4)
		}, rlCall{biz.LayerAnonRefresh, "anon_refresh:203.0.113.9", rlConfig.AnonymousRefreshIP}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := &recordingLimiter{}
			l, err := biz.NewRateLimits(r, rlConfig)
			require.NoError(t, err)
			require.NoError(t, c.run(l))
			assert.Equal(t, []rlCall{c.want}, r.calls)
		})
	}
}

func TestRateLimitsAllowPrincipal(t *testing.T) {
	t.Parallel()
	limited := errorx.ResourceExhausted(errorx.ReasonRateLimited, "超限").WithMetadata("retry_after_ms", "10")
	user := &principal.Principal{Type: principal.TypeUser, ID: userA, TenantID: tenantA}
	delegated := &principal.Principal{Type: principal.TypeUser, ID: userA, TenantID: tenantB, HomeTenantID: tenantA}
	app := &principal.Principal{Type: principal.TypeApp, ID: userA, TenantID: tenantB}
	tenantLayer := func(t32 string) rlCall { return rlCall{biz.LayerTenant, "tenant:" + t32, rlConfig.Tenant} }
	cases := []struct {
		name string
		p    *principal.Principal
		app  *biz.AppRateLimit
		deny map[biz.RateLimitLayer]error
		want []rlCall
		err  error
	}{
		{name: "用户：租户层后用户层", p: user, want: []rlCall{
			tenantLayer(tenantA32), {biz.LayerUser, "user:" + tenantA32 + ":" + userA32, rlConfig.User},
		}},
		{name: "代租户：租户层取目标租户，用户层取本人租户", p: delegated, want: []rlCall{
			tenantLayer(tenantB32), {biz.LayerUser, "user:" + tenantA32 + ":" + userA32, rlConfig.User},
		}},
		{name: "应用未设置 rate_limit 取默认", p: app, want: []rlCall{
			tenantLayer(tenantB32), {biz.LayerApp, "app:" + tenantB32 + ":" + userA32, rlConfig.AppDefault},
		}},
		{name: "应用 rate_limit 以秒为周期", p: app, app: &biz.AppRateLimit{RequestsPerSecond: 7, Burst: 3}, want: []rlCall{
			tenantLayer(tenantB32),
			{biz.LayerApp, "app:" + tenantB32 + ":" + userA32, biz.Limit{Rate: 7, Burst: 3, Period: time.Second}},
		}},
		{
			name: "租户层超限不再判定用户层", p: user, deny: map[biz.RateLimitLayer]error{biz.LayerTenant: limited},
			want: []rlCall{tenantLayer(tenantA32)}, err: limited,
		},
		{name: "用户层超限", p: user, deny: map[biz.RateLimitLayer]error{biz.LayerUser: limited}, want: []rlCall{
			tenantLayer(tenantA32), {biz.LayerUser, "user:" + tenantA32 + ":" + userA32, rlConfig.User},
		}, err: limited},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := &recordingLimiter{deny: c.deny}
			l, err := biz.NewRateLimits(r, rlConfig)
			require.NoError(t, err)
			err = l.AllowPrincipal(context.Background(), c.p, c.app)
			if c.err != nil {
				require.ErrorIs(t, err, c.err)
				assert.Equal(t, "10", errorx.From(err).Metadata()["retry_after_ms"])
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, c.want, r.calls)
		})
	}
}

func TestRateLimitsBadPrincipal(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	m := mock.NewMockRateLimiter(ctrl) // 非法主体不调用限流器
	l, err := biz.NewRateLimits(m, rlConfig)
	require.NoError(t, err)
	for name, p := range map[string]*principal.Principal{
		"nil":   nil,
		"服务主体":  {Type: principal.TypeService, ID: "apigw", TenantID: tenantA},
		"缺少租户":  {Type: principal.TypeUser, ID: userA},
		"缺少 ID": {Type: principal.TypeApp, TenantID: tenantA},
		"未指定类型": {ID: userA, TenantID: tenantA},
	} {
		err := l.AllowPrincipal(context.Background(), p, nil)
		assert.Equal(t, errorx.CodeInternal, errorx.From(err).Code(), name)
	}
}

func TestNewRateLimitsValidation(t *testing.T) {
	t.Parallel()
	_, err := biz.NewRateLimits(nil, rlConfig)
	require.Error(t, err)
	bad := rlConfig
	bad.User.Burst = 0
	_, err = biz.NewRateLimits(&recordingLimiter{}, bad)
	require.Error(t, err)
	bad = rlConfig
	bad.AppDefault.Period = 0
	_, err = biz.NewRateLimits(&recordingLimiter{}, bad)
	require.Error(t, err)
	assert.Equal(t, []biz.RateLimitLayer{"ip", "anon", "anon_refresh", "tenant", "user", "app"}, biz.RateLimitLayers)
}
