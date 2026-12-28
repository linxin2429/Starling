package biz_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 测试替身（TEST-22）：内存 AK 缓存、可阻塞的回源、可配置的预过滤与回源限额、回源结果计数。

// testSecret 是测试中的 SK：断言它不出现在任何格式化输出与错误消息中（低熵取值，不会被 gitleaks 判为疑似密钥）。
const testSecret = "sk-biz-test-secret-value"

var akTenant = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000aa")

// accessKeyOf 返回租户 tenant 的一个格式合法的 AK（随机段由 suffix 决定，26 位小写 base32）。
func accessKeyOf(tenant uuid.UUID, suffix string) string {
	return "ak1-" + hex.EncodeToString(tenant[:]) + "-" + strings.Repeat("a", 26-len(suffix)) + suffix
}

func grantFor(ak string) biz.AccessKeyGrant {
	return biz.AccessKeyGrant{
		AccessKey: ak, TenantID: akTenant, AppID: "0190a6b2-6c1e-7cc0-8000-0000000000a1", AppName: "demo",
		Secret: biz.SecretKey(testSecret), Roles: []string{"reader"}, Scopes: []string{"*"},
		DataScope: principal.ScopeOrg, OrgIDs: []string{"d1"},
		IPAllowlist: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")},
		RateLimit:   &biz.AppRateLimit{RequestsPerSecond: 5, Burst: 5},
	}
}

// memCache 是内存 AK 缓存（失效代数由测试推进）。
type memCache struct {
	mu       sync.Mutex
	entries  map[string]biz.AccessKeyGrant
	expires  map[string]time.Time
	gen      uint64
	puts     int
	missGets int // 大于 0 时接下来的 Get 即使有条目也按未命中返回（复现 Get 与共享调用之间的竞争）
}

func newMemCache() *memCache {
	return &memCache{entries: map[string]biz.AccessKeyGrant{}, expires: map[string]time.Time{}}
}

func (c *memCache) Get(ak string) (biz.AccessKeyGrant, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.entries[ak]
	if ok && c.missGets > 0 {
		c.missGets--
		return biz.AccessKeyGrant{}, false
	}
	return g, ok
}

func (c *memCache) Peek(ak string) (biz.AccessKeyGrant, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.entries[ak]
	return g, ok
}

func (c *memCache) Generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

func (c *memCache) Put(g biz.AccessKeyGrant, expiresAt time.Time, gen uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.puts++
	if gen != c.gen {
		return false
	}
	c.entries[g.AccessKey], c.expires[g.AccessKey] = g, expiresAt
	return true
}

func (c *memCache) bump() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
}

// fakeResolver 按 AK 返回结果；gate 非 nil 时阻塞到关闭（并在进入时通知 entered）。
type fakeResolver struct {
	mu      sync.Mutex
	grants  map[string]biz.AccessKeyGrant
	err     error
	calls   int
	gate    chan struct{}
	entered chan struct{}
	before  func() // 返回结果之前执行（模拟回源期间发生失效）
}

func (r *fakeResolver) ResolveAccessKey(ctx context.Context, ak string) (biz.AccessKeyGrant, error) {
	r.mu.Lock()
	r.calls++
	gate, entered := r.gate, r.entered
	r.mu.Unlock()
	if entered != nil {
		entered <- struct{}{}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return biz.AccessKeyGrant{}, ctx.Err()
		}
	}
	if r.before != nil {
		r.before()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return biz.AccessKeyGrant{}, r.err
	}
	g, ok := r.grants[ak]
	if !ok {
		return biz.AccessKeyGrant{}, fmt.Errorf("%w: ACCESS_KEY_NOT_FOUND", biz.ErrAccessKeyNotFound)
	}
	return g, nil
}

func (r *fakeResolver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// fakePrecheck 返回固定的预过滤结果。
type fakePrecheck struct {
	result biz.TenantPrecheck
	err    error
	calls  int
}

func (p *fakePrecheck) PrecheckTenant(context.Context, uuid.UUID) (biz.TenantPrecheck, error) {
	p.calls++
	return p.result, p.err
}

// fakeLimits 记录回源限额的消耗；ipGate 非 nil 时 AllowIP 先通知 ipEntered（非 nil 时），再阻塞到 ipGate 关闭。
type fakeLimits struct {
	mu          sync.Mutex
	ipErr       error
	ipErrFor    map[netip.Addr]error // 只对列出的客户端 IP 返回的错误（优先于 ipErr）
	globalOK    bool
	wait        time.Duration
	ipCalls     int
	globalCalls int
	clientIPs   []netip.Addr
	ipGate      chan struct{}
	ipEntered   chan netip.Addr
}

func (l *fakeLimits) AllowIP(_ context.Context, client netip.Addr) error {
	l.mu.Lock()
	l.ipCalls++
	l.clientIPs = append(l.clientIPs, client)
	gate, entered := l.ipGate, l.ipEntered
	err := l.ipErr
	if e, ok := l.ipErrFor[client]; ok {
		err = e
	}
	l.mu.Unlock()
	if entered != nil {
		entered <- client
	}
	if gate != nil {
		<-gate
	}
	return err
}

func (l *fakeLimits) AllowGlobal() (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.globalCalls++
	return l.wait, l.globalOK
}

func (l *fakeLimits) snapshot() (ipCalls, globalCalls int, clientIPs []netip.Addr) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ipCalls, l.globalCalls, slices.Clone(l.clientIPs)
}

// resolveCounts 记录 access_key_resolves 的 result。
type resolveCounts struct {
	mu sync.Mutex
	m  map[string]int
}

func (c *resolveCounts) AccessKeyResolve(result string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]int{}
	}
	c.m[result]++
}

func (c *resolveCounts) get(result string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m[result]
}

func (c *resolveCounts) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.m {
		n += v
	}
	return n
}

// recv 在 5 秒内从 ch 收到一个值，否则判定失败（用于断言某个并发步骤确实发生）。
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("等待超时：%s", what)
		var zero T
		return zero
	}
}

type akFixture struct {
	keys     *biz.AccessKeys
	cache    *memCache
	resolver *fakeResolver
	precheck *fakePrecheck
	limits   *fakeLimits
	metrics  *resolveCounts
	clock    *clock.Fake
}

func newAKFixture(t *testing.T) *akFixture {
	t.Helper()
	f := &akFixture{
		cache: newMemCache(), resolver: &fakeResolver{grants: map[string]biz.AccessKeyGrant{}},
		precheck: &fakePrecheck{result: biz.PrecheckActive}, limits: &fakeLimits{globalOK: true},
		metrics: &resolveCounts{}, clock: clock.NewFake(t0),
	}
	var err error
	f.keys, err = biz.NewAccessKeys(f.cache, f.resolver, f.precheck, f.limits, f.metrics, f.clock,
		biz.AccessKeysConfig{TTL: time.Minute})
	require.NoError(t, err)
	return f
}

// trackJoins 让每个加入或发起共享调用的请求向返回的通道发送一次（容量 n）。
func (f *akFixture) trackJoins(n int) <-chan struct{} {
	ch := make(chan struct{}, n)
	biz.SetJoinedHook(f.keys, func() { ch <- struct{}{} })
	return ch
}

var clientAddr = netip.MustParseAddr("10.1.2.3")

func TestParseAccessKeyTenant(t *testing.T) {
	t.Parallel()
	valid := accessKeyOf(akTenant, "x7")
	tests := []struct {
		name string
		ak   string
		ok   bool
	}{
		{"合法", valid, true},
		{"前缀错误", "ak2-" + valid[4:], false},
		{"过短", valid[:62], false},
		{"过长", valid + "a", false},
		{"租户段大写", "ak1-" + strings.ToUpper(valid[4:36]) + valid[36:], false},
		{"租户段非十六进制", "ak1-" + strings.Repeat("g", 32) + valid[36:], false},
		{"缺少分隔符", valid[:36] + "a" + valid[37:], false},
		{"随机段含非法字符", valid[:37] + strings.Repeat("1", 26), false},
		{"随机段大写", valid[:37] + strings.Repeat("A", 26), false},
		{"空", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id, ok := biz.ParseAccessKeyTenant(tc.ak)
			assert.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, akTenant, id)
			}
		})
	}
}

// FuzzParseAccessKeyTenant：任意输入不 panic；解析成功时输入必然是规范格式，且租户段与解析结果一致。
func FuzzParseAccessKeyTenant(f *testing.F) {
	f.Add(accessKeyOf(akTenant, "x7"))
	f.Add("ak1-")
	f.Add(strings.Repeat("a", 63))
	f.Fuzz(func(t *testing.T, s string) {
		id, ok := biz.ParseAccessKeyTenant(s)
		if !ok {
			return
		}
		require.Len(t, s, 63)
		assert.Equal(t, "ak1-"+hex.EncodeToString(id[:])+"-", s[:37])
		for _, c := range s[37:] {
			assert.True(t, (c >= 'a' && c <= 'z') || (c >= '2' && c <= '7'), s)
		}
	})
}

func TestCheckAppSource(t *testing.T) {
	t.Parallel()
	g := grantFor(accessKeyOf(akTenant, "a"))
	g.IPAllowlist = append(g.IPAllowlist, netip.MustParsePrefix("2001:db8::/32"))
	tests := []struct {
		name  string
		allow []netip.Prefix
		ip    netip.Addr
		want  error
	}{
		{"白名单为空不限制", nil, clientAddr, nil},
		{"白名单为空时无效地址也放行", nil, netip.Addr{}, nil},
		{"IPv4 命中", g.IPAllowlist, clientAddr, nil},
		{"IPv4 映射地址按 IPv4 判定", g.IPAllowlist, netip.MustParseAddr("::ffff:10.9.9.9"), nil},
		{"IPv6 命中", g.IPAllowlist, netip.MustParseAddr("2001:db8::1"), nil},
		{"不在白名单", g.IPAllowlist, netip.MustParseAddr("192.168.1.1"), biz.ErrAppIPDenied},
		{"无效地址", g.IPAllowlist, netip.Addr{}, biz.ErrAppIPDenied},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gg := g
			gg.IPAllowlist = tc.allow
			err := biz.CheckAppSource(gg, tc.ip)
			if tc.want == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tc.want)
			}
		})
	}
}

func TestAppPrincipal(t *testing.T) {
	t.Parallel()
	g := grantFor(accessKeyOf(akTenant, "a"))
	g.AccessKeyRef, g.AppRevision = "0190a6b2-6c1e-7cc0-8000-0000000000f2", 42
	p := biz.AppPrincipal(g)
	assert.Equal(t, &principal.Principal{
		Type: principal.TypeApp, ID: g.AppID, Name: "demo", TenantID: akTenant.String(), Roles: []string{"reader"},
		AccessKeyRef: g.AccessKeyRef, AppRevision: 42,
		DataScope: principal.ScopeOrg, OrgIDs: []string{"d1"}, Scopes: []string{"*"},
	}, p)
	assert.Zero(t, p.PermVersion)
	p.Roles[0] = "changed"
	assert.Equal(t, "reader", g.Roles[0], "主体不与缓存条目共享切片")
}

// TestSecretKeyRedacted：SK 在 fmt 的各个动词、slog 与 JSON 中都输出 ******。
func TestSecretKeyRedacted(t *testing.T) {
	t.Parallel()
	g := grantFor(accessKeyOf(akTenant, "a"))
	verbs := []string{"%v", "%+v", "%#v", "%s", "%x", "%X", "%q", "%d"}
	out := make([]string, 0, 2*len(verbs)+2)
	for _, verb := range verbs {
		out = append(out, fmt.Sprintf(verb, g), fmt.Sprintf(verb, g.Secret))
	}
	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("grant", "grant", g, "sk", g.Secret)
	slog.New(slog.NewTextHandler(&logs, nil)).Info("grant", "grant", g, "sk", g.Secret)
	out = append(out, logs.String())
	js, err := json.Marshal(g)
	require.NoError(t, err)
	out = append(out, string(js))
	for _, s := range out {
		assert.NotContains(t, s, testSecret)
		assert.NotContains(t, s, hex.EncodeToString([]byte(testSecret)))
	}
	assert.Equal(t, "******", g.Secret.String())
	assert.Equal(t, "******", g.Secret.GoString())
	assert.Equal(t, testSecret, string(g.Secret), "显式转换得到原始字节")
}

func TestAccessKeysLookup(t *testing.T) {
	t.Parallel()
	ak := accessKeyOf(akTenant, "a")
	future := t0.Add(30 * time.Second)
	tests := []struct {
		name       string
		ak         string
		setup      func(f *akFixture)
		wantReason string
		wantCode   errorx.Code
		wantMeta   map[string]string
		wantMetric string
		wantCalls  int
		wantCached bool
		wantExpiry time.Time
		wantQuota  bool // 请求到达回源限额（预过滤通过且缓存未命中）
	}{
		{
			name: "格式不符不回源", ak: "ak1-bad", wantReason: "SIGNATURE_INVALID",
		},
		{
			name: "缓存命中不回源", ak: ak,
			setup:      func(f *akFixture) { f.cache.entries[ak] = grantFor(ak) },
			wantCached: true,
		},
		{
			name: "租户已停用不回源", ak: ak,
			setup:      func(f *akFixture) { f.precheck.result = biz.PrecheckDisabled },
			wantReason: "SIGNATURE_INVALID", wantMetric: biz.ResolvePrecheckRejected,
		},
		{
			name: "租户不在表中不回源", ak: ak,
			setup:      func(f *akFixture) { f.precheck.result = biz.PrecheckUnknown },
			wantReason: "SIGNATURE_INVALID", wantMetric: biz.ResolvePrecheckRejected,
		},
		{
			name: "预过滤读取失败 503", ak: ak,
			setup:      func(f *akFixture) { f.precheck.err = biz.ErrStateUnavailable },
			wantReason: "UNAVAILABLE", wantCode: errorx.CodeUnavailable,
		},
		{
			name: "超过 IP 层限额 429", ak: ak,
			setup: func(f *akFixture) {
				f.limits.ipErr = errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁").
					WithMetadata("retry_after_ms", "1500")
			},
			wantReason: "RATE_LIMITED", wantCode: errorx.CodeResourceExhausted,
			wantMeta: map[string]string{"retry_after_ms": "1500"}, wantQuota: true,
		},
		{
			name: "超过全局限额 503", ak: ak,
			setup: func(f *akFixture) {
				f.limits.globalOK, f.limits.wait = false, 1200*time.Millisecond
			},
			wantReason: "UNAVAILABLE", wantCode: errorx.CodeUnavailable,
			wantMeta: map[string]string{biz.MetadataRetryAfterSeconds: "2"}, wantMetric: biz.ResolveThrottled,
			wantQuota: true,
		},
		{
			name: "AK 不存在不缓存", ak: ak, wantReason: "SIGNATURE_INVALID", wantMetric: biz.ResolveNotFound,
			wantCalls: 1, wantQuota: true,
		},
		{
			name: "iam 或 KMS 不可用 503 不缓存", ak: ak,
			setup: func(f *akFixture) {
				f.resolver.err = fmt.Errorf("%w: KMS", biz.ErrResolverUnavailable)
			},
			wantReason: "UNAVAILABLE", wantCode: errorx.CodeUnavailable, wantMetric: biz.ResolveUnavailable,
			wantMeta: map[string]string{biz.MetadataRetryAfterSeconds: "1"}, wantCalls: 1, wantQuota: true,
		},
		{
			name: "其他回源错误 503", ak: ak,
			setup:      func(f *akFixture) { f.resolver.err = errors.New("权限配置错误") },
			wantReason: "UNAVAILABLE", wantCode: errorx.CodeUnavailable, wantMetric: biz.ResolveError, wantCalls: 1,
			wantQuota: true,
		},
		{
			name: "iam 返回的租户不一致", ak: ak,
			setup: func(f *akFixture) {
				g := grantFor(ak)
				g.TenantID = uuid.New()
				f.resolver.grants[ak] = g
			},
			wantReason: "UNAVAILABLE", wantCode: errorx.CodeUnavailable, wantMetric: biz.ResolveError, wantCalls: 1,
			wantQuota: true,
		},
		{
			name: "找到后缓存 ttl", ak: ak,
			setup:      func(f *akFixture) { f.resolver.grants[ak] = grantFor(ak) },
			wantMetric: biz.ResolveFound, wantCalls: 1, wantCached: true, wantExpiry: t0.Add(time.Minute),
			wantQuota: true,
		},
		{
			name: "缓存不越过 expire_time", ak: ak,
			setup: func(f *akFixture) {
				g := grantFor(ak)
				g.ExpireTime = future
				f.resolver.grants[ak] = g
			},
			wantMetric: biz.ResolveFound, wantCalls: 1, wantCached: true, wantExpiry: future, wantQuota: true,
		},
		{
			name: "已过 expire_time 的结果照常返回但不缓存", ak: ak,
			setup: func(f *akFixture) {
				g := grantFor(ak)
				g.ExpireTime = t0
				f.resolver.grants[ak] = g
			},
			wantMetric: biz.ResolveFound, wantCalls: 1, wantQuota: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newAKFixture(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			g, err := f.keys.Lookup(context.Background(), tc.ak, clientAddr)
			if tc.wantReason != "" {
				require.Error(t, err)
				e := errorx.From(err)
				assert.Equal(t, tc.wantReason, e.Reason())
				if tc.wantCode != 0 {
					assert.Equal(t, tc.wantCode, e.Code())
				}
				for k, v := range tc.wantMeta {
					assert.Equal(t, v, e.Metadata()[k], k)
				}
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.ak, g.AccessKey)
			}
			wantIP, wantGlobal := 0, 0
			if tc.wantQuota {
				wantIP = 1
				if f.limits.ipErr == nil {
					wantGlobal = 1
				}
			}
			assert.Equal(t, wantIP, f.limits.ipCalls, "akres 只在预过滤通过且缓存未命中时消耗")
			assert.Equal(t, wantGlobal, f.limits.globalCalls, "全局令牌桶只在 akres 放行后消耗")
			if tc.wantMetric != "" {
				assert.Equal(t, 1, f.metrics.get(tc.wantMetric))
				assert.Equal(t, 1, f.metrics.total(), "只记录一个 result")
			} else {
				assert.Zero(t, f.metrics.total(), "不记录 access_key_resolves")
			}
			assert.Equal(t, tc.wantCalls, f.resolver.count())
			_, cached := f.cache.Get(tc.ak)
			assert.Equal(t, tc.wantCached, cached)
			if !tc.wantExpiry.IsZero() {
				assert.Equal(t, tc.wantExpiry, f.cache.expires[tc.ak])
			}
			if err != nil {
				assert.NotContains(t, err.Error(), testSecret)
			}
		})
	}
}

// TestAccessKeysLookupInvalidatedDuringResolve：回源期间发生失效时，结果照常返回但不写入缓存。
func TestAccessKeysLookupInvalidatedDuringResolve(t *testing.T) {
	t.Parallel()
	f := newAKFixture(t)
	ak := accessKeyOf(akTenant, "a")
	f.resolver.grants[ak] = grantFor(ak)
	f.resolver.before = f.cache.bump
	g, err := f.keys.Lookup(context.Background(), ak, clientAddr)
	require.NoError(t, err)
	assert.Equal(t, ak, g.AccessKey)
	assert.Equal(t, 1, f.cache.puts)
	_, cached := f.cache.Get(ak)
	assert.False(t, cached, "回源开始后发生过失效，结果不写入缓存")
}

// TestAccessKeysLookupSharedResolve：同一 AK、同一客户端 IP 的并发未命中合并为一次回源，只消耗一次回源限额；第一个等待者
// 取消后，其他等待者仍拿到结果，结果写入缓存。
func TestAccessKeysLookupSharedResolve(t *testing.T) {
	t.Parallel()
	const waiters = 5
	f := newAKFixture(t)
	ak := accessKeyOf(akTenant, "a")
	f.resolver.grants[ak] = grantFor(ak)
	f.resolver.gate, f.resolver.entered = make(chan struct{}), make(chan struct{}, 1)
	joined := f.trackJoins(1 + waiters)

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() {
		_, err := f.keys.Lookup(firstCtx, ak, clientAddr)
		first <- err
	}()
	recv(t, f.resolver.entered, "共享调用开始回源")

	results := make(chan error, waiters)
	for range waiters {
		go func() {
			g, err := f.keys.Lookup(context.Background(), ak, clientAddr)
			if err == nil && g.AccessKey != ak {
				err = errors.New("结果不一致")
			}
			results <- err
		}()
	}
	// 第一个请求与全部等待者都在共享调用结束前（gate 未关闭）进入了共享调用；若等待者另起回源，下面的 count()==1 会失败
	for range 1 + waiters {
		recv(t, joined, "请求进入共享调用")
	}
	cancelFirst()
	require.ErrorIs(t, <-first, context.Canceled, "第一个等待者按自己的 ctx 退出")
	close(f.resolver.gate)
	for range waiters {
		require.NoError(t, <-results)
	}
	assert.Equal(t, 1, f.resolver.count(), "并发未命中只回源一次")
	assert.Equal(t, 1, f.limits.ipCalls, "只消耗一次回源限额")
	assert.Equal(t, []netip.Addr{clientAddr}, f.limits.clientIPs)
	_, cached := f.cache.Get(ak)
	assert.True(t, cached)
	assert.Empty(t, joined, "没有额外的共享调用")
}

// TestAccessKeysLookupInvalidatedJoinsNewFlight：失效之后到达的请求不加入失效之前开始的共享调用，另起回源；
// 新代数的结果写入缓存。
func TestAccessKeysLookupInvalidatedJoinsNewFlight(t *testing.T) {
	t.Parallel()
	f := newAKFixture(t)
	ak := accessKeyOf(akTenant, "a")
	f.resolver.grants[ak] = grantFor(ak)
	// entered 容量为 2：第二次回源不会阻塞在通知上
	f.resolver.gate, f.resolver.entered = make(chan struct{}), make(chan struct{}, 2)

	results := make(chan error, 2)
	lookup := func() {
		g, err := f.keys.Lookup(context.Background(), ak, clientAddr)
		if err == nil && g.AccessKey != ak {
			err = errors.New("结果不一致")
		}
		results <- err
	}
	go lookup()
	recv(t, f.resolver.entered, "失效之前的共享调用开始回源")
	f.cache.bump() // 模拟 InvalidateAccessKeys
	go lookup()
	recv(t, f.resolver.entered, "失效之后的请求另起回源（加入旧共享调用时收不到）")
	close(f.resolver.gate)
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	assert.Equal(t, 2, f.resolver.count(), "失效之后的请求单独回源")
	assert.Equal(t, 2, f.limits.ipCalls)
	_, cached := f.cache.Get(ak)
	assert.True(t, cached, "新代数的共享调用写入缓存")
}

// TestAccessKeysLookupIPLimitNotShared：akres 层的判定不跨 IP 共享。IP A 已超限、其共享调用尚未结束时，同一 AK 来自 IP B
// 的请求另起共享调用：A 得到 429，B 拿到结果并写入缓存，只回源一次。
func TestAccessKeysLookupIPLimitNotShared(t *testing.T) {
	t.Parallel()
	f := newAKFixture(t)
	ak := accessKeyOf(akTenant, "a")
	f.resolver.grants[ak] = grantFor(ak)
	ipA, ipB := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("198.51.100.2")
	f.limits.ipErrFor = map[netip.Addr]error{
		ipA: errorx.ResourceExhausted(errorx.ReasonRateLimited, "请求过于频繁").WithMetadata("retry_after_ms", "1000"),
	}
	f.limits.ipGate, f.limits.ipEntered = make(chan struct{}), make(chan netip.Addr, 2)

	type result struct {
		g   biz.AccessKeyGrant
		err error
	}
	resA, resB := make(chan result, 1), make(chan result, 1)
	go func() {
		g, err := f.keys.Lookup(context.Background(), ak, ipA)
		resA <- result{g, err}
	}()
	assert.Equal(t, ipA, recv(t, f.limits.ipEntered, "A 的共享调用进入 akres"))
	go func() {
		g, err := f.keys.Lookup(context.Background(), ak, ipB)
		resB <- result{g, err}
	}()
	assert.Equal(t, ipB, recv(t, f.limits.ipEntered, "B 另起共享调用（加入 A 的共享调用时收不到）"))
	close(f.limits.ipGate)

	a, b := <-resA, <-resB
	require.Error(t, a.err)
	assert.Equal(t, "RATE_LIMITED", errorx.From(a.err).Reason(), "A 按自己的 IP 得到 429")
	require.NoError(t, b.err, "B 不受 A 的 akres 超限影响")
	assert.Equal(t, ak, b.g.AccessKey)
	assert.Equal(t, 1, f.resolver.count(), "只有 B 的共享调用回源")
	ipCalls, globalCalls, ips := f.limits.snapshot()
	assert.Equal(t, 2, ipCalls)
	assert.Equal(t, 1, globalCalls, "A 被 akres 拒绝，不消耗全局令牌桶")
	assert.ElementsMatch(t, []netip.Addr{ipA, ipB}, ips)
	_, cached := f.cache.Get(ak)
	assert.True(t, cached)
}

// TestAccessKeysLookupGlobalThrottleShared：同一 IP 的等待者共享全局令牌桶的 503，不重新回源。
func TestAccessKeysLookupGlobalThrottleShared(t *testing.T) {
	t.Parallel()
	const waiters = 3
	f := newAKFixture(t)
	ak := accessKeyOf(akTenant, "a")
	f.limits.globalOK, f.limits.wait = false, time.Second
	f.limits.ipGate, f.limits.ipEntered = make(chan struct{}), make(chan netip.Addr, 1)
	joined := f.trackJoins(1 + waiters)

	results := make(chan error, 1+waiters)
	lookup := func() {
		_, err := f.keys.Lookup(context.Background(), ak, clientAddr)
		results <- err
	}
	go lookup()
	recv(t, f.limits.ipEntered, "共享调用进入 akres")
	for range waiters {
		go lookup()
	}
	for range 1 + waiters {
		recv(t, joined, "请求进入共享调用")
	}
	close(f.limits.ipGate)
	for range 1 + waiters {
		err := <-results
		require.Error(t, err)
		assert.Equal(t, "UNAVAILABLE", errorx.From(err).Reason())
		assert.Equal(t, "1", errorx.From(err).Metadata()[biz.MetadataRetryAfterSeconds])
	}
	ipCalls, globalCalls, _ := f.limits.snapshot()
	assert.Equal(t, 1, ipCalls, "等待者不重新消耗 akres")
	assert.Equal(t, 1, globalCalls, "等待者共享同一次全局令牌桶判定")
	assert.Equal(t, 1, f.metrics.get(biz.ResolveThrottled))
	assert.Zero(t, f.resolver.count())
}

// TestAccessKeysLookupPeekBeforeQuota：Get 未命中之后上一个共享调用已写入缓存时，共享调用开头的二次查缓存直接返回，
// 不执行预过滤、不消耗回源限额、不回源，也不记录 access_key_resolves。
func TestAccessKeysLookupPeekBeforeQuota(t *testing.T) {
	t.Parallel()
	f := newAKFixture(t)
	ak := accessKeyOf(akTenant, "a")
	f.cache.entries[ak] = grantFor(ak)
	f.cache.missGets = 1
	g, err := f.keys.Lookup(context.Background(), ak, clientAddr)
	require.NoError(t, err)
	assert.Equal(t, ak, g.AccessKey)
	assert.Zero(t, f.resolver.count())
	assert.Zero(t, f.precheck.calls)
	assert.Zero(t, f.limits.ipCalls)
	assert.Zero(t, f.limits.globalCalls)
	assert.Zero(t, f.metrics.total())
}

func TestClientIPKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		addr netip.Addr
		want string
	}{
		{"IPv4 原样", netip.MustParseAddr("10.1.2.3"), "10.1.2.3"},
		{"IPv4 映射地址取 IPv4", netip.MustParseAddr("::ffff:10.1.2.3"), "10.1.2.3"},
		{"IPv6 聚合到 /64", netip.MustParseAddr("2001:db8:1:2::1"), "2001:db8:1:2::/64"},
		{"同一 /64 的另一个地址", netip.MustParseAddr("2001:db8:1:2:ffff::9"), "2001:db8:1:2::/64"},
		{"IPv6 带 zone", netip.MustParseAddr("fe80::1%eth0"), "fe80::/64"},
		{"无效地址", netip.Addr{}, "unknown"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, biz.ClientIPKey(tc.addr))
		})
	}
}

func TestNewAccessKeysValidation(t *testing.T) {
	t.Parallel()
	f := newAKFixture(t)
	_, err := biz.NewAccessKeys(nil, f.resolver, f.precheck, f.limits, f.metrics, f.clock,
		biz.AccessKeysConfig{TTL: time.Minute})
	require.Error(t, err)
	_, err = biz.NewAccessKeys(f.cache, f.resolver, f.precheck, f.limits, f.metrics, f.clock, biz.AccessKeysConfig{})
	require.Error(t, err)
}
