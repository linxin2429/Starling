package service

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// AK/SK 认证的测试替身：内存缓存与回源、放行的预过滤与回源限额、记录调用的应用状态判定。

const akSecret = "sk-service-test-secret"

var (
	akTenantID = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000aa")
	testAK     = "ak1-" + hex.EncodeToString(akTenantID[:]) + "-" + strings.Repeat("b", 26)
	akNow      = time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
)

type akStore struct {
	mu     sync.Mutex
	grants map[string]biz.AccessKeyGrant
}

func (s *akStore) Get(string) (biz.AccessKeyGrant, bool)          { return biz.AccessKeyGrant{}, false }
func (s *akStore) Generation() uint64                             { return 0 }
func (s *akStore) Put(biz.AccessKeyGrant, time.Time, uint64) bool { return true }
func (s *akStore) Peek(string) (biz.AccessKeyGrant, bool)         { return biz.AccessKeyGrant{}, false }
func (s *akStore) AccessKeyResolve(string)                        {}
func (s *akStore) AllowIP(context.Context, netip.Addr) error      { return nil }
func (s *akStore) AllowGlobal() (time.Duration, bool)             { return 0, true }
func (s *akStore) PrecheckTenant(context.Context, uuid.UUID) (biz.TenantPrecheck, error) {
	return biz.PrecheckActive, nil
}

func (s *akStore) ResolveAccessKey(_ context.Context, ak string) (biz.AccessKeyGrant, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.grants[ak]
	if !ok {
		return biz.AccessKeyGrant{}, biz.ErrAccessKeyNotFound
	}
	return g, nil
}

// appGuard 记录 CheckApp 的参数，按 err 返回。
type appGuard struct {
	err      error
	tenant   uuid.UUID
	signedAt time.Time
}

func (g *appGuard) CheckApp(_ context.Context, tenant uuid.UUID, signedAt time.Time) error {
	g.tenant, g.signedAt = tenant, signedAt
	return g.err
}

type akEnv struct {
	auth   *AccessKeyAuth
	guard  *appGuard
	nonces *authn.MemoryNonceStore
	store  *akStore
	clock  *clock.Fake
}

func newAKEnv(t *testing.T) *akEnv {
	t.Helper()
	return newAKEnvWithWindow(t, authn.DefaultSignatureWindow)
}

func newAKEnvWithWindow(t *testing.T, window time.Duration) *akEnv {
	t.Helper()
	e := &akEnv{guard: &appGuard{}, clock: clock.NewFake(akNow), store: &akStore{grants: map[string]biz.AccessKeyGrant{
		testAK: {
			AccessKey: testAK, TenantID: akTenantID, AppID: "app-1", AppName: "demo", Secret: biz.SecretKey(akSecret),
			Roles: []string{"reader"}, DataScope: principal.ScopeAll,
			IPAllowlist: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")},
			RateLimit:   &biz.AppRateLimit{RequestsPerSecond: 3, Burst: 6},
		},
	}}}
	keys, err := biz.NewAccessKeys(e.store, e.store, e.store, e.store, e.store, e.clock, biz.AccessKeysConfig{TTL: time.Minute})
	require.NoError(t, err)
	e.nonces, err = authn.NewMemoryNonceStore(e.clock, 100)
	require.NoError(t, err)
	e.auth, err = NewAccessKeyAuth(AccessKeyAuthConfig{Window: window, MaxBodyBytes: 1 << 10}, keys, e.nonces,
		e.guard, e.clock)
	require.NoError(t, err)
	return e
}

// signed 返回以 secret 签名、来源 IP 为 ip 的请求。
func (e *akEnv) signed(t *testing.T, ak, secret, ip string, headers map[string]string) *http.Request {
	t.Helper()
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://gw.example/api/v1/users:batchGet?names=users/u1", strings.NewReader(`{"a":1}`))
	r.Header.Set("Content-Type", "application/json")
	s, err := authn.NewAKSKSigner(ak, []byte(secret), e.clock)
	require.NoError(t, err)
	require.NoError(t, s.Sign(r))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	if ip != "" {
		r.RemoteAddr = ip
		httpx.ClientIP(nil)(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
			r = req
		})).ServeHTTP(httptest.NewRecorder(), r)
	}
	return r
}

func TestAccessKeyAuthOK(t *testing.T) {
	t.Parallel()
	e := newAKEnv(t)
	r := e.signed(t, testAK, akSecret, "10.1.2.3", nil)
	p, rl, err := e.auth.Authenticate(r, biz.Route{})
	require.NoError(t, err)
	assert.Equal(t, &principal.Principal{
		Type: principal.TypeApp, ID: "app-1", Name: "demo", TenantID: akTenantID.String(), Roles: []string{"reader"},
		DataScope: principal.ScopeAll,
	}, p)
	assert.Equal(t, &biz.AppRateLimit{RequestsPerSecond: 3, Burst: 6}, rl)
	assert.Equal(t, akTenantID, e.guard.tenant)
	assert.True(t, akNow.Equal(e.guard.signedAt), "CheckApp 收到已签名的 X-Iot-Timestamp")
	body, err := io.ReadAll(r.Body)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":1}`, string(body), "请求体可被后续处理重新读取")
	assert.Equal(t, 1, e.nonces.Len())
}

func TestAccessKeyAuthFailures(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		ak        string
		secret    string
		ip        string
		headers   map[string]string
		guardErr  error
		reason    string
		nonceUsed bool
	}{
		{
			name: "AK 不存在", ak: "ak1-" + strings.Repeat("0", 32) + "-" + strings.Repeat("b", 26), secret: akSecret,
			ip: "10.1.2.3", reason: "SIGNATURE_INVALID",
		},
		{name: "AK 格式不符", ak: "other-key", secret: akSecret, ip: "10.1.2.3", reason: "SIGNATURE_INVALID"},
		{name: "签名不匹配", ak: testAK, secret: "wrong", ip: "10.1.2.3", reason: "SIGNATURE_INVALID"},
		{
			name: "来源 IP 不在白名单且不占用 nonce", ak: testAK, secret: akSecret, ip: "192.168.1.1",
			reason: "APP_IP_DENIED",
		},
		{name: "没有还原的客户端 IP", ak: testAK, secret: akSecret, reason: "APP_IP_DENIED"},
		{
			name: "租户已停用", ak: testAK, secret: akSecret, ip: "10.1.2.3", guardErr: biz.ErrTenantDisabled,
			reason: "TENANT_DISABLED", nonceUsed: true,
		},
		{
			name: "nonce 恢复窗口", ak: testAK, secret: akSecret, ip: "10.1.2.3", guardErr: biz.ErrSignatureExpired,
			reason: "SIGNATURE_EXPIRED", nonceUsed: true,
		},
		{
			name: "带 X-Tenant-Id", ak: testAK, secret: akSecret, ip: "10.1.2.3",
			headers: map[string]string{HeaderTenantID: akTenantID.String()}, reason: "TENANT_MISMATCH", nonceUsed: true,
		},
		{
			name: "租户已停用优先于 X-Tenant-Id", ak: testAK, secret: akSecret, ip: "10.1.2.3",
			headers: map[string]string{HeaderTenantID: akTenantID.String()}, guardErr: biz.ErrTenantDisabled,
			reason: "TENANT_DISABLED", nonceUsed: true,
		},
		{
			name: "nonce 恢复窗口优先于 X-Tenant-Id", ak: testAK, secret: akSecret, ip: "10.1.2.3",
			headers: map[string]string{HeaderTenantID: akTenantID.String()}, guardErr: biz.ErrSignatureExpired,
			reason: "SIGNATURE_EXPIRED", nonceUsed: true,
		},
		{
			name: "签名版本非法", ak: testAK, secret: akSecret, ip: "10.1.2.3",
			headers: map[string]string{authn.HeaderSignatureVersion: "v0"}, reason: "SIGNATURE_INVALID",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAKEnv(t)
			e.guard.err = tc.guardErr
			_, _, err := e.auth.Authenticate(e.signed(t, tc.ak, tc.secret, tc.ip, tc.headers), biz.Route{})
			require.Error(t, err)
			assert.Equal(t, tc.reason, errorx.ReasonOf(err))
			assert.NotContains(t, err.Error(), akSecret)
			assert.Equal(t, tc.nonceUsed, e.nonces.Len() == 1, "nonce 只在签名与白名单都通过后占用")
		})
	}
}

func TestAccessKeyAuthReplay(t *testing.T) {
	t.Parallel()
	e := newAKEnv(t)
	r := e.signed(t, testAK, akSecret, "10.1.2.3", nil)
	replay := r.Clone(r.Context())
	replay.Body = io.NopCloser(strings.NewReader(`{"a":1}`))
	_, _, err := e.auth.Authenticate(r, biz.Route{})
	require.NoError(t, err)
	_, _, err = e.auth.Authenticate(replay, biz.Route{})
	assert.Equal(t, "NONCE_REPLAYED", errorx.ReasonOf(err))
}

// TestAccessKeyAuthNoHolder：没有请求内容器时 SecretLookup 与签名后钩子 fail closed（实现缺陷）。
func TestAccessKeyAuthNoHolder(t *testing.T) {
	t.Parallel()
	e := newAKEnv(t)
	keys, err := biz.NewAccessKeys(e.store, e.store, e.store, e.store, e.store, e.clock, biz.AccessKeysConfig{TTL: time.Minute})
	require.NoError(t, err)
	_, err = secretLookup{keys: keys}.SecretKey(context.Background(), testAK)
	assert.ErrorIs(t, err, errNoGrant)
	err = checkSource(context.Background(), nil, testAK)
	assert.ErrorIs(t, err, errNoGrant)
	ctx := context.WithValue(context.Background(), grantKey{}, &grantHolder{})
	assert.ErrorIs(t, checkSource(ctx, nil, testAK), errNoGrant, "内容器为空")
	_, err = NewAccessKeyAuth(AccessKeyAuthConfig{Window: time.Minute, MaxBodyBytes: 1}, nil, e.nonces, e.guard, e.clock)
	require.Error(t, err)
	_, err = NewAccessKeyAuth(AccessKeyAuthConfig{}, keys, e.nonces, e.guard, e.clock)
	require.Error(t, err, "时间窗与请求体上限非法")
	assert.NotContains(t, fmt.Sprint(e.store.grants[testAK]), akSecret)
}

func TestSignedAppWindow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		window, skew time.Duration
		expired      bool
	}{
		{"兼容配置仍接受边界", 10 * time.Minute, -5 * time.Minute, false},
		{"过时一秒", 10 * time.Minute, -5*time.Minute - time.Second, true},
		{"未来一秒越界", 10 * time.Minute, 5*time.Minute + time.Second, true},
		{"更严的网关配置优先", time.Minute, -2 * time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newAKEnvWithWindow(t, tc.window)
			g := e.store.grants[testAK]
			g.AccessKeyRef, g.AppRevision = "0190a6b2-6c1e-7cc0-8000-0000000000f2", 99
			e.store.grants[testAK] = g
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://test/action", nil)
			r.RemoteAddr = "10.1.1.1:1234"
			s, err := authn.NewAKSKSigner(testAK, []byte(akSecret), clock.NewFake(akNow.Add(tc.skew)))
			require.NoError(t, err)
			require.NoError(t, s.Sign(r))
			httpx.ClientIP(nil)(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				_, _, err := e.auth.Authenticate(req, biz.Route{RequireAppIdentity: true})
				if tc.expired {
					require.Equal(t, "SIGNATURE_EXPIRED", errorx.ReasonOf(err))
					assert.Zero(t, e.nonces.Len())
				} else {
					require.NoError(t, err)
				}
			})).ServeHTTP(httptest.NewRecorder(), r)
		})
	}
}

func TestSignedAppIdentity(t *testing.T) {
	t.Parallel()
	ref := "0190a6b2-6c1e-7cc0-8000-0000000000f2"
	for _, tc := range []struct {
		name string
		edit func(*biz.AccessKeyGrant, *http.Request)
	}{
		{"完整主体", nil},
		{"没有密钥引用", func(g *biz.AccessKeyGrant, _ *http.Request) { g.AccessKeyRef = "" }},
		{"没有应用修订", func(g *biz.AccessKeyGrant, _ *http.Request) { g.AppRevision = 0 }},
		{"密钥刚好过期", func(g *biz.AccessKeyGrant, _ *http.Request) { g.ExpireTime = akNow }},
		{"空 Bearer 头", func(_ *biz.AccessKeyGrant, r *http.Request) { r.Header.Set("Authorization", "") }},
		{"重复 Content-Type", func(_ *biz.AccessKeyGrant, r *http.Request) { r.Header.Add("Content-Type", "text/plain") }},
		{"缺少 nonce", func(_ *biz.AccessKeyGrant, r *http.Request) { r.Header.Del(authn.HeaderNonce) }},
		{"伪造来源 IP", func(_ *biz.AccessKeyGrant, r *http.Request) { r.Header.Set("X-Iot-Client-Ip", "10.1.1.1") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newAKEnv(t)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://test/action", strings.NewReader("{}"))
			r.RemoteAddr = "10.1.1.1:1234"
			r.Header.Set("Content-Type", "application/json")
			s, err := authn.NewAKSKSigner(testAK, []byte(akSecret), e.clock)
			require.NoError(t, err)
			require.NoError(t, s.Sign(r))
			g := e.store.grants[testAK]
			g.AccessKeyRef, g.AppRevision = ref, 99
			if tc.edit != nil {
				tc.edit(&g, r)
			}
			e.store.grants[testAK] = g
			httpx.ClientIP(nil)(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				r = req
			})).ServeHTTP(httptest.NewRecorder(), r)
			p, _, err := e.auth.Authenticate(r, biz.Route{RequireAppIdentity: true})
			if tc.edit != nil {
				require.ErrorIs(t, err, biz.ErrSignatureInvalid)
				require.Nil(t, p)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, ref, p.AccessKeyRef)
			assert.Equal(t, int64(99), p.AppRevision)
		})
	}
}
