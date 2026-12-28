package data_test

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

var (
	akT0      = time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	akTenant1 = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a1")
	akTenant2 = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a2")
)

// testSK 是测试中的 SK：断言它不出现在错误消息中。
const testSK = "sk-data-test-secret-value"

// metricValue 返回 reg 中名为 name、标签完全包含 labels 的计数器或 gauge 之和。
func metricValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
	next:
		for _, m := range mf.GetMetric() {
			got := map[string]string{}
			for _, lp := range m.GetLabel() {
				got[lp.GetName()] = lp.GetValue()
			}
			for k, v := range labels {
				if got[k] != v {
					continue next
				}
			}
			sum += m.GetCounter().GetValue() + m.GetGauge().GetValue()
		}
	}
	return sum
}

func newMetrics(t *testing.T) (*data.Metrics, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	return m, reg
}

func grantOf(ak string, tenant uuid.UUID) biz.AccessKeyGrant {
	return biz.AccessKeyGrant{AccessKey: ak, TenantID: tenant, AppID: "app", Secret: biz.SecretKey(testSK)}
}

func newCache(t *testing.T, maxEntries int) (*data.AccessKeyCache, *clock.Fake, *prometheus.Registry) {
	t.Helper()
	m, reg := newMetrics(t)
	clk := clock.NewFake(akT0)
	c, err := data.NewAccessKeyCache(maxEntries, clk, m)
	require.NoError(t, err)
	return c, clk, reg
}

func TestAccessKeyCacheGetPut(t *testing.T) {
	t.Parallel()
	c, clk, reg := newCache(t, 10)
	_, ok := c.Get("a")
	assert.False(t, ok)
	require.True(t, c.Put(grantOf("a", akTenant1), akT0.Add(time.Minute), c.Generation()))
	g, ok := c.Get("a")
	require.True(t, ok)
	assert.Equal(t, "a", g.AccessKey)
	assert.Equal(t, 1.0, metricValue(t, reg, "iot_apigw_access_key_cache_entries", nil))

	clk.Advance(time.Minute)
	_, ok = c.Get("a")
	assert.False(t, ok, "到期的条目按未命中处理并删除")
	assert.Zero(t, c.Len())
	assert.Equal(t, 1.0, metricValue(t, reg, "iot_apigw_access_key_cache_requests_total",
		map[string]string{"result": "hit"}))
	assert.Equal(t, 2.0, metricValue(t, reg, "iot_apigw_access_key_cache_requests_total",
		map[string]string{"result": "miss"}))
	assert.Zero(t, metricValue(t, reg, "iot_apigw_access_key_cache_entries", nil))

	assert.False(t, c.Put(grantOf("b", akTenant1), akT0, c.Generation()), "已到期的条目不写入")
}

func TestAccessKeyCacheLRU(t *testing.T) {
	t.Parallel()
	c, _, reg := newCache(t, 2)
	exp := akT0.Add(time.Minute)
	require.True(t, c.Put(grantOf("a", akTenant1), exp, 0))
	require.True(t, c.Put(grantOf("b", akTenant1), exp, 0))
	_, ok := c.Get("a") // a 变为最近使用
	require.True(t, ok)
	require.True(t, c.Put(grantOf("c", akTenant2), exp, 0))
	_, ok = c.Get("b")
	assert.False(t, ok, "最久未使用的 b 被淘汰")
	_, ok = c.Get("a")
	assert.True(t, ok)
	assert.Equal(t, 2, c.Len())
	assert.Equal(t, 2.0, metricValue(t, reg, "iot_apigw_access_key_cache_entries", nil))

	// 覆盖写入同一 AK 不增加条目，租户索引随之更新
	require.True(t, c.Put(grantOf("a", akTenant2), exp, 0))
	assert.Equal(t, 2, c.Len())
	c.InvalidateTenant(akTenant1.String())
	_, ok = c.Get("a")
	assert.True(t, ok, "a 已改属租户 2，不随租户 1 失效")
}

// TestAccessKeyCachePeek：Peek 命中、未命中与过期都不计入命中率、不调整 LRU 顺序；过期条目留给 Get 删除。
func TestAccessKeyCachePeek(t *testing.T) {
	t.Parallel()
	requests := func(reg *prometheus.Registry) float64 {
		return metricValue(t, reg, "iot_apigw_access_key_cache_requests_total", nil)
	}
	t.Run("命中不调整 LRU", func(t *testing.T) {
		t.Parallel()
		c, _, reg := newCache(t, 2)
		exp := akT0.Add(time.Minute)
		require.True(t, c.Put(grantOf("a", akTenant1), exp, 0))
		require.True(t, c.Put(grantOf("b", akTenant1), exp, 0))
		g, ok := c.Peek("a")
		require.True(t, ok)
		assert.Equal(t, "a", g.AccessKey)
		require.True(t, c.Put(grantOf("c", akTenant1), exp, 0))
		_, ok = c.Peek("a")
		assert.False(t, ok, "Peek 不使 a 变为最近使用，a 仍被淘汰")
		_, ok = c.Peek("b")
		assert.True(t, ok)
		assert.Zero(t, requests(reg))
	})
	t.Run("未命中", func(t *testing.T) {
		t.Parallel()
		c, _, reg := newCache(t, 2)
		_, ok := c.Peek("a")
		assert.False(t, ok)
		assert.Zero(t, requests(reg))
	})
	t.Run("过期返回 false 且不删除", func(t *testing.T) {
		t.Parallel()
		c, clk, reg := newCache(t, 2)
		require.True(t, c.Put(grantOf("a", akTenant1), akT0.Add(time.Minute), 0))
		clk.Advance(time.Minute)
		_, ok := c.Peek("a")
		assert.False(t, ok)
		assert.Equal(t, 1, c.Len(), "过期条目由 Get 删除")
		assert.Zero(t, requests(reg))
	})
}

func TestAccessKeyCacheInvalidation(t *testing.T) {
	t.Parallel()
	exp := akT0.Add(time.Minute)
	tests := []struct {
		name       string
		invalidate func(c *data.AccessKeyCache)
		scope      string
		remain     []string
	}{
		{
			"列出的 AK", func(c *data.AccessKeyCache) { c.InvalidateAccessKeys(akTenant1.String(), []string{"a", "x"}) },
			"keys",
			[]string{"b", "c"},
		},
		{
			"AK 与租户不一致也失效", func(c *data.AccessKeyCache) { c.InvalidateAccessKeys(akTenant1.String(), []string{"c"}) },
			"keys",
			[]string{"a", "b"},
		},
		{
			"整个租户", func(c *data.AccessKeyCache) { c.InvalidateTenant(akTenant1.String()) },
			"tenant",
			[]string{"c"},
		},
		{"租户 ID 非法时清空", func(c *data.AccessKeyCache) { c.InvalidateTenant("bad") }, "all", nil},
		{"清空", func(c *data.AccessKeyCache) { c.Purge() }, "all", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _, reg := newCache(t, 10)
			require.True(t, c.Put(grantOf("a", akTenant1), exp, 0))
			require.True(t, c.Put(grantOf("b", akTenant1), exp, 0))
			require.True(t, c.Put(grantOf("c", akTenant2), exp, 0))
			gen := c.Generation()
			tc.invalidate(c)
			assert.Greater(t, c.Generation(), gen, "任何失效都推进失效代数")
			for _, ak := range []string{"a", "b", "c"} {
				_, ok := c.Get(ak)
				assert.Equal(t, strings.Contains(strings.Join(tc.remain, ","), ak), ok, ak)
			}
			assert.Equal(t, 1.0, metricValue(t, reg, "iot_apigw_access_key_cache_invalidations_total",
				map[string]string{"scope": tc.scope}))
			assert.False(t, c.Put(grantOf("d", akTenant1), exp, gen), "失效前开始的回源结果不写入")
			assert.True(t, c.Put(grantOf("d", akTenant1), exp, c.Generation()))
		})
	}
}

func TestNewAccessKeyCacheValidation(t *testing.T) {
	t.Parallel()
	m, _ := newMetrics(t)
	_, err := data.NewAccessKeyCache(0, clock.Real(), m)
	require.Error(t, err)
	_, err = data.NewAccessKeyCache(1, nil, m)
	require.Error(t, err)
}

// fakeResolve 是 bufconn 上的 iam InternalService：按 handle 返回 ResolveAccessKey 的结果。
type fakeResolve struct {
	iamv1.UnimplementedInternalServiceServer
	handle func(ctx context.Context, req *iamv1.ResolveAccessKeyRequest) (*iamv1.ResolveAccessKeyResponse, error)
}

func (f *fakeResolve) ResolveAccessKey(ctx context.Context, req *iamv1.ResolveAccessKeyRequest,
) (*iamv1.ResolveAccessKeyResponse, error) {
	return f.handle(ctx, req)
}

func newResolver(t *testing.T, f *fakeResolve, timeout time.Duration) *data.AccessKeyResolver {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(gs, f)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	cfg := grpcx.DefaultClientConfig("passthrough:///bufnet")
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, staticToken("t"), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	r, err := data.NewAccessKeyResolver(conn, timeout)
	require.NoError(t, err)
	return r
}

func validResponse() *iamv1.ResolveAccessKeyResponse {
	return &iamv1.ResolveAccessKeyResponse{
		TenantId: akTenant1.String(), AppId: "0190a6b2-6c1e-7cc0-8000-0000000000f1", AppDisplayName: "demo",
		AccessKeyRef: "0190a6b2-6c1e-7cc0-8000-0000000000f2", AppRevision: 42,
		SecretAccessKey: testSK, RoleCodes: []string{"reader"}, Scopes: []string{"*"},
		DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, DepartmentIds: []string{"d1"},
		IpAllowlist: []string{"10.0.0.0/8", "192.168.1.7", "::ffff:172.16.0.0/108", "2001:db8::1/32"},
		RateLimit:   &iamv1.App_RateLimit{RequestsPerSecond: 20},
		ExpireTime:  timestamppb.New(akT0.Add(time.Hour)),
	}
}

func TestAccessKeyResolverConvert(t *testing.T) {
	t.Parallel()
	var got string
	r := newResolver(t, &fakeResolve{handle: func(_ context.Context, req *iamv1.ResolveAccessKeyRequest,
	) (*iamv1.ResolveAccessKeyResponse, error) {
		got = req.GetAccessKeyId()
		return validResponse(), nil
	}}, time.Second)
	g, err := r.ResolveAccessKey(context.Background(), "ak1-x")
	require.NoError(t, err)
	assert.Equal(t, "ak1-x", got)
	assert.Equal(t, biz.AccessKeyGrant{
		AccessKey: "ak1-x", TenantID: akTenant1, AppID: "0190a6b2-6c1e-7cc0-8000-0000000000f1", AppName: "demo",
		AccessKeyRef: "0190a6b2-6c1e-7cc0-8000-0000000000f2", AppRevision: 42,
		Secret: biz.SecretKey(testSK), Roles: []string{"reader"}, Scopes: []string{"*"},
		DataScope: principal.ScopeOrgAndBelow, OrgIDs: []string{"d1"},
		IPAllowlist: []netip.Prefix{
			netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("192.168.1.7/32"),
			netip.MustParsePrefix("172.16.0.0/12"), netip.MustParsePrefix("2001:db8::/32"),
		},
		RateLimit:  &biz.AppRateLimit{RequestsPerSecond: 20, Burst: 20},
		ExpireTime: akT0.Add(time.Hour),
	}, g)
}

func TestAccessKeyResolverLegacyIdentity(t *testing.T) {
	t.Parallel()
	r := newResolver(t, &fakeResolve{handle: func(context.Context, *iamv1.ResolveAccessKeyRequest,
	) (*iamv1.ResolveAccessKeyResponse, error) {
		resp := validResponse()
		resp.AccessKeyRef, resp.AppRevision = "", 0
		return resp, nil
	}}, time.Second)
	g, err := r.ResolveAccessKey(t.Context(), "ak1-x")
	require.NoError(t, err)
	assert.Equal(t, akTenant1, g.TenantID)
	assert.Empty(t, g.AccessKeyRef)
	assert.Zero(t, g.AppRevision)
}

func TestAccessKeyResolverInvalidResponse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(r *iamv1.ResolveAccessKeyResponse)
	}{
		{"租户 ID 非法", func(r *iamv1.ResolveAccessKeyResponse) { r.TenantId = "x" }},
		{"应用 ID 非法", func(r *iamv1.ResolveAccessKeyResponse) { r.AppId = "" }},
		{"缺少密钥引用", func(r *iamv1.ResolveAccessKeyResponse) { r.AccessKeyRef = "" }},
		{"密钥引用非法", func(r *iamv1.ResolveAccessKeyResponse) { r.AccessKeyRef = "invalid" }},
		{"密钥引用为零", func(r *iamv1.ResolveAccessKeyResponse) { r.AccessKeyRef = uuid.Nil.String() }},
		{"缺少应用修订", func(r *iamv1.ResolveAccessKeyResponse) { r.AppRevision = 0 }},
		{"应用修订为负", func(r *iamv1.ResolveAccessKeyResponse) { r.AppRevision = -1 }},
		{"SK 为空", func(r *iamv1.ResolveAccessKeyResponse) { r.SecretAccessKey = "" }},
		{"数据范围非法", func(r *iamv1.ResolveAccessKeyResponse) { r.DataScope = 9 }},
		{"白名单项无法解析", func(r *iamv1.ResolveAccessKeyResponse) { r.IpAllowlist = []string{"10.0.0.0/8", "bad"} }},
		{"白名单 IPv4 映射前缀过短", func(r *iamv1.ResolveAccessKeyResponse) { r.IpAllowlist = []string{"::ffff:0:0/90"} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newResolver(t, &fakeResolve{handle: func(context.Context, *iamv1.ResolveAccessKeyRequest,
			) (*iamv1.ResolveAccessKeyResponse, error) {
				resp := validResponse()
				tc.mutate(resp)
				return resp, nil
			}}, time.Second)
			_, err := r.ResolveAccessKey(context.Background(), "ak1-x")
			require.Error(t, err)
			assert.NotErrorIs(t, err, biz.ErrAccessKeyNotFound)
			assert.NotErrorIs(t, err, biz.ErrResolverUnavailable)
			assert.NotContains(t, err.Error(), testSK)
		})
	}
}

func TestAccessKeyResolverErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want error // nil 表示两类标记都不是
	}{
		{"不存在", status.Error(codes.NotFound, "ACCESS_KEY_NOT_FOUND"), biz.ErrAccessKeyNotFound},
		{"不可用", status.Error(codes.Unavailable, "kms"), biz.ErrResolverUnavailable},
		{"内部错误", status.Error(codes.Internal, "boom"), biz.ErrResolverUnavailable},
		{"权限不足", status.Error(codes.PermissionDenied, "caller"), nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newResolver(t, &fakeResolve{handle: func(context.Context, *iamv1.ResolveAccessKeyRequest,
			) (*iamv1.ResolveAccessKeyResponse, error) {
				return nil, tc.err
			}}, time.Second)
			_, err := r.ResolveAccessKey(context.Background(), "ak1-x")
			require.Error(t, err)
			if tc.want != nil {
				assert.ErrorIs(t, err, tc.want)
			} else {
				assert.NotErrorIs(t, err, biz.ErrAccessKeyNotFound)
				assert.NotErrorIs(t, err, biz.ErrResolverUnavailable)
			}
		})
	}
}

// TestAccessKeyResolverBudget：回源与请求解耦（请求 ctx 已取消仍照常完成），iam 卡住时在 timeout 预算内返回不可用。
func TestAccessKeyResolverBudget(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	r := newResolver(t, &fakeResolve{handle: func(ctx context.Context, _ *iamv1.ResolveAccessKeyRequest,
	) (*iamv1.ResolveAccessKeyResponse, error) {
		select {
		case <-release:
			return validResponse(), nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}}, 10*time.Second)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	close(release)
	_, err := r.ResolveAccessKey(canceled, "ak1-x")
	require.NoError(t, err, "回源 ctx 与请求解耦")

	stuck := newResolver(t, &fakeResolve{handle: func(ctx context.Context, _ *iamv1.ResolveAccessKeyRequest,
	) (*iamv1.ResolveAccessKeyResponse, error) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}}, 300*time.Millisecond)
	start := time.Now()
	_, err = stuck.ResolveAccessKey(context.Background(), "ak1-x")
	require.ErrorIs(t, err, biz.ErrResolverUnavailable)
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestNewAccessKeyResolverValidation(t *testing.T) {
	t.Parallel()
	_, err := data.NewAccessKeyResolver(nil, time.Second)
	require.Error(t, err)
}

func TestRateLimitIPKey(t *testing.T) {
	t.Parallel()
	tests := map[string]netip.Addr{
		"10.1.2.3":          netip.MustParseAddr("10.1.2.3"),
		"10.1.2.4":          netip.MustParseAddr("::ffff:10.1.2.4"),
		"2001:db8:1:2::/64": netip.MustParseAddr("2001:db8:1:2:3:4:5:6"),
		"fe80::/64":         netip.MustParseAddr("fe80::1%eth0"),
		"unknown":           {},
	}
	for want, addr := range tests {
		assert.Equal(t, want, data.RateLimitIPKey(addr), addr.String())
	}
}

// deadValkey 返回连接不可达地址、快速失败的 Valkey 客户端。
func deadValkey(t *testing.T) redis.UniversalClient {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 取一个空闲端口后立即关闭
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	c := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestResolveLimitsFallback：Valkey 不可用时 akres 层降级到进程内（限额 ÷ degraded_divisor）并计数；全局令牌桶为进程内。
func TestResolveLimitsFallback(t *testing.T) {
	t.Parallel()
	m, reg := newMetrics(t)
	rl, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	l, err := data.NewResolveLimits(deadValkey(t), rl, m, clock.NewFake(akT0), data.ResolveLimitsConfig{
		IP:     ratelimit.Limit{Rate: 10, Burst: 4, Period: time.Second},
		Global: ratelimit.Limit{Rate: 1, Burst: 2, Period: time.Second},
		Layer:  data.LayerConfig{ValkeyTimeout: 100 * time.Millisecond, DegradedDivisor: 2, LocalCapacity: 10},
	})
	require.NoError(t, err)
	ip := netip.MustParseAddr("10.1.2.3")
	require.NoError(t, l.AllowIP(context.Background(), ip))
	require.NoError(t, l.AllowIP(context.Background(), ip))
	err = l.AllowIP(context.Background(), ip)
	require.Error(t, err, "降级后突发为 4 ÷ 2")
	assert.Equal(t, "RATE_LIMITED", errorx.ReasonOf(err))
	assert.NoError(t, l.AllowIP(context.Background(), netip.MustParseAddr("10.1.2.4")), "按 IP 分别计数")
	assert.Equal(t, 4.0, metricValue(t, reg, "iot_apigw_ratelimit_fallbacks_total",
		map[string]string{"limiter": data.LimiterAKRes}))
	assert.Equal(t, 1.0, metricValue(t, reg, "iot_ratelimit_requests_total",
		map[string]string{"limiter": data.LimiterAKRes, "result": "limited"}))

	_, ok := l.AllowGlobal()
	assert.True(t, ok)
	_, ok = l.AllowGlobal()
	assert.True(t, ok)
	wait, ok := l.AllowGlobal()
	assert.False(t, ok, "全局突发为 2")
	assert.Positive(t, wait)
	assert.Equal(t, 1.0, metricValue(t, reg, "iot_ratelimit_requests_total",
		map[string]string{"limiter": data.LimiterAKResGlobal, "result": "limited"}))
}

func TestNewResolveLimitsValidation(t *testing.T) {
	t.Parallel()
	m, reg := newMetrics(t)
	rl, err := ratelimit.NewMetrics(reg)
	require.NoError(t, err)
	good := data.ResolveLimitsConfig{
		IP: ratelimit.PerSecond(1), Global: ratelimit.PerSecond(1),
		Layer: data.LayerConfig{ValkeyTimeout: time.Second, DegradedDivisor: 1, LocalCapacity: 1},
	}
	bad := good
	bad.Global = ratelimit.Limit{}
	_, err = data.NewResolveLimits(deadValkey(t), rl, m, clock.Real(), bad)
	require.Error(t, err)
	bad = good
	bad.Layer.DegradedDivisor = 0
	_, err = data.NewResolveLimits(deadValkey(t), rl, m, clock.Real(), bad)
	require.Error(t, err)
	_, err = data.NewLayerLimiter(nil, rl, m, clock.Real(), "x", good.Layer)
	require.Error(t, err)
}

// TestNonceStoreUnavailable：Valkey 不可用时 Claim 返回 UNAVAILABLE（Retry-After 1）并计 state_store_errors{op="write"}。
func TestNonceStoreUnavailable(t *testing.T) {
	t.Parallel()
	m, reg := newMetrics(t)
	s, err := data.NewNonceStore(deadValkey(t), m)
	require.NoError(t, err)
	_, err = s.Claim(context.Background(), "ak:n", time.Minute)
	require.Error(t, err)
	e := errorx.From(err)
	assert.Equal(t, errorx.CodeUnavailable, e.Code())
	assert.Equal(t, "1", e.Metadata()[biz.MetadataRetryAfterSeconds])
	assert.Equal(t, 1.0, metricValue(t, reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "write"}))

	_, err = data.NewNonceStore(nil, m)
	require.Error(t, err)
	_, err = data.NewNonceStore(deadValkey(t), nil)
	require.Error(t, err)
}
