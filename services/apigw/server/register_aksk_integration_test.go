//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// T3 的装配集成测试（设计第 16、18 节）：在 T2 的环境（Valkey、进程内 NATS、TCP 假 iam InternalService）之上，假 iam
// 另外实现 ResolveAccessKey；客户端以 authn.AKSKSigner 签名，经 apigw 访问 bufconn 假 iam 的 ListUsers。

// akSecretValue 是测试应用的 SK：断言它不出现在日志与指标中（低熵取值，不会被 gitleaks 判为疑似密钥）。
const akSecretValue = "sk-apigw-it-secret-value"

// akInternal 在 T2 的假 InternalService 之上实现 ResolveAccessKey：按 AK 返回响应，err 非 nil 时返回错误，gate 非 nil 时
// 阻塞到关闭或调用方截止。
type akInternal struct {
	*fakeInternal
	mu     sync.Mutex
	keys   map[string]*iamv1.ResolveAccessKeyResponse
	err    error
	gate   chan struct{}
	called int
}

func (f *akInternal) ResolveAccessKey(ctx context.Context, req *iamv1.ResolveAccessKeyRequest,
) (*iamv1.ResolveAccessKeyResponse, error) {
	f.mu.Lock()
	f.called++
	gate, err := f.gate, f.err
	resp, ok := f.keys[req.GetAccessKeyId()]
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	switch {
	case err != nil:
		return nil, err
	case !ok:
		return nil, status.Error(codes.NotFound, "ACCESS_KEY_NOT_FOUND")
	}
	return resp, nil
}

func (f *akInternal) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.called
}

func (f *akInternal) update(fn func(f *akInternal)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

// t3Env 是带 AK/SK 认证的 apigw 实例。
type t3Env struct {
	*t2Env
	ak     *akInternal
	tenant uuid.UUID
}

func startT3(t *testing.T, natsURL, serverURL string, mutate func(*conf.Config)) *t3Env {
	t.Helper()
	return startT3WithOptions(t, t2Options{natsURL: natsURL, serverURL: serverURL, mutate: mutate})
}

func startT3WithOptions(t *testing.T, opts t2Options) *t3Env {
	t.Helper()
	ak := &akInternal{fakeInternal: newFakeInternal(), keys: map[string]*iamv1.ResolveAccessKeyResponse{}}
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 测试监听
	require.NoError(t, err)
	gs := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(gs, ak)
	go func() { _ = gs.Serve(l) }()
	t.Cleanup(gs.Stop)
	opts.internal = ak.fakeInternal
	mutate := opts.mutate
	opts.mutate = func(c *conf.Config) {
		c.IAMInternal.Target = "passthrough:///" + l.Addr().String()
		if mutate != nil {
			mutate(c)
		}
	}
	e := startT2(t, opts)
	te := &t3Env{t2Env: e, ak: ak, tenant: idgen.New()}
	e.internal.set(te.tenant, iamv1.Tenant_STATE_ACTIVE, 1)
	// 缺口回调完成且租户状态表重新同步（AK 路径的预过滤与 CheckApp 都以它为前提）
	e.waitSettled(t, e.auth(t, newIdent(te.tenant)))
	return te
}

// akEncoding 是 AK 随机段的编码（ADR-0025）：小写 base32，无填充。
var akEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// randomKey 返回该租户下一个格式合法的随机 AK（iam 中不存在，除非经 newKey 登记）。
func (e *t3Env) randomKey() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read 不会返回错误
	return "ak1-" + hex.EncodeToString(e.tenant[:]) + "-" + akEncoding.EncodeToString(b[:])
}

// newKey 在假 iam 中登记一个应用 AK（租户为 te.tenant），返回 AK。
func (e *t3Env) newKey(allow ...string) string {
	ak := e.randomKey()
	e.ak.update(func(f *akInternal) {
		f.keys[ak] = &iamv1.ResolveAccessKeyResponse{
			TenantId: e.tenant.String(), AppId: idgen.NewString(), AppDisplayName: "demo",
			SecretAccessKey: akSecretValue, RoleCodes: []string{"reader"}, Scopes: []string{"iam:user:read"},
			DataScope: iamv1.DataScope_DATA_SCOPE_ALL, IpAllowlist: allow,
		}
	})
	return ak
}

// signed 构造以 ak 与 SK 签名的 GET /api/v1/users 请求。签名时间比当前晚 1 分钟（仍在 ±5 分钟时间窗内）：测试环境的
// 纪元刚由首个请求初始化，处于 nonce 恢复窗口，时间戳不晚于纪元加余量的签名会被拒绝（设计第 6.1 节）。
func (e *t3Env) signed(t *testing.T, ak string, headers map[string]string) *http.Request {
	t.Helper()
	return e.signedAt(t, ak, headers, time.Minute)
}

// signedAt 与 signed 相同，签名时间为当前时间加 offset。
func (e *t3Env) signedAt(t *testing.T, ak string, headers map[string]string, offset time.Duration) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, e.baseURL+usersPath, http.NoBody)
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	s, err := authn.NewAKSKSigner(ak, []byte(akSecretValue), offsetClock{clock.Real(), offset})
	require.NoError(t, err)
	require.NoError(t, s.Sign(req))
	return req
}

func (e *t3Env) send(t *testing.T, req *http.Request) reply {
	t.Helper()
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	r := reply{status: resp.StatusCode, header: resp.Header, raw: string(raw)}
	if resp.StatusCode >= 400 {
		require.NoError(t, json.Unmarshal(raw, &r.body), r.raw)
	}
	return r
}

// call 以 ak 签名发送一次请求。
func (e *t3Env) call(t *testing.T, ak string, headers map[string]string) reply {
	t.Helper()
	return e.send(t, e.signed(t, ak, headers))
}

// publishAppChanged 以 iam 的身份发布 dom.iam.app.changed。
func (e *t3Env) publishAppChanged(t *testing.T, appID string, keys []string, change iamv1.AppChangedPayload_Change) {
	t.Helper()
	e.publish(t, "app", "changed", e.tenant, e.tenant, 0, time.Now(), &iamv1.AppChangedPayload{
		AppId: appID, AccessKeyIds: keys, Change: change,
	})
}

// TestAccessKeyAuth：签名调用到达后端（应用主体）、缓存命中不再回源、来源 IP 白名单、nonce 重放、X-Tenant-Id、
// 不存在的 AK 与不在表中的租户；SK 不出现在日志与指标中。
func TestAccessKeyAuth(t *testing.T) {
	t.Parallel()
	e := startT3(t, "", "", nil)
	ak := e.newKey("127.0.0.1/32")

	r := e.call(t, ak, nil)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	p := e.verifyPrincipal(t, e.iam.last(t).md)
	assert.Equal(t, principal.TypeApp, p.Type)
	assert.Equal(t, e.ak.keys[ak].GetAppId(), p.ID)
	assert.Equal(t, e.tenant.String(), p.TenantID)
	assert.Zero(t, p.PermVersion)
	assert.Equal(t, []string{"iam:user:read"}, p.Scopes)
	assertWhitelisted(t, e.iam.last(t).md)

	r = e.call(t, ak, nil)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Equal(t, 1, e.ak.calls(), "缓存命中不再回源")
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_access_key_cache_requests_total", `result="miss"`))
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_access_key_cache_requests_total", `result="hit"`))
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_access_key_resolves_total", `result="found"`))
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_access_key_cache_entries"), 1.0)
	assert.Equal(t, 2.0, e.metric(t, "iot_apigw_auth_requests_total", `auth="aksk"`, `result="ok"`))

	// nonce 重放
	req := e.signed(t, ak, nil)
	require.Equal(t, http.StatusOK, e.send(t, req.Clone(context.Background())).status)
	r = e.send(t, req)
	assert.Equal(t, http.StatusUnauthorized, r.status)
	assert.Equal(t, "NONCE_REPLAYED", r.body.Reason)

	// 应用不能代租户
	r = e.call(t, ak, map[string]string{"X-Tenant-Id": idgen.NewString()})
	assert.Equal(t, http.StatusForbidden, r.status)
	assert.Equal(t, "TENANT_MISMATCH", r.body.Reason)

	// 来源 IP 不在白名单：403，不占用 nonce（同一签名请求在白名单放开后仍可用）
	denied := e.newKey("10.0.0.0/8")
	req = e.signed(t, denied, nil)
	r = e.send(t, req.Clone(context.Background()))
	assert.Equal(t, http.StatusForbidden, r.status)
	assert.Equal(t, "APP_IP_DENIED", r.body.Reason)
	nonce := req.Header.Get(authn.HeaderNonce)
	n, err := e.rdb.Exists(context.Background(), "iot:nonce:apigw:"+denied+":"+nonce).Result()
	require.NoError(t, err)
	assert.Zero(t, n, "白名单拒绝不占用 nonce")

	// 不存在的 AK：401，不缓存
	r = e.call(t, e.randomKey(), nil)
	assert.Equal(t, http.StatusUnauthorized, r.status)
	assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason)
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_access_key_resolves_total", `result="not_found"`))

	// 租户不在表中：401，不回源
	calls := e.ak.calls()
	akres := e.metric(t, "iot_ratelimit_requests_total", `limiter="apigw_akres"`)
	other := idgen.New()
	r = e.call(t, "ak1-"+hex.EncodeToString(other[:])+"-"+strings.Repeat("c", 26), nil)
	assert.Equal(t, http.StatusUnauthorized, r.status)
	assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason)
	assert.Equal(t, calls, e.ak.calls())
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_access_key_resolves_total", `result="precheck_rejected"`))
	assert.Equal(t, akres, e.metric(t, "iot_ratelimit_requests_total", `limiter="apigw_akres"`), "预过滤拒绝不消耗回源限额")

	// 租户已停用：缓存命中的 AK 在 nonce 之后被拒
	e.internal.set(e.tenant, iamv1.Tenant_STATE_DISABLED, 2)
	e.tenantEvent(t, e.tenant, "disabled", 2)
	require.Eventually(t, func() bool {
		r = e.call(t, ak, nil)
		return r.status == http.StatusBadRequest && r.body.Reason == "TENANT_DISABLED"
	}, 20*time.Second, 50*time.Millisecond)

	assert.NotContains(t, e.logs.String(), akSecretValue, "SK 不进日志")
	assert.NotContains(t, e.metrics(t), akSecretValue, "SK 不进指标")
}

// TestAccessKeyNonceLossRecovery：纪元与 nonce 一起丢失后，已用过的签名请求仍被拒绝，重新签名的请求放行
// （ADR-0031 约定 8）。
func TestAccessKeyNonceLossRecovery(t *testing.T) {
	t.Parallel()
	e := startT3(t, "", "", nil)
	ctx := context.Background()
	ak := e.newKey()

	// 纪元早于恢复窗口：按当前时间签名的请求放行，重放由 nonce 拒绝
	require.NoError(t, e.rdb.Set(ctx, data.KeyEpoch, time.Now().Add(-time.Hour).UnixMilli(), 0).Err())
	captured := e.signedAt(t, ak, nil, 0)
	r := e.send(t, captured.Clone(ctx))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	r = e.send(t, captured.Clone(ctx))
	require.Equal(t, http.StatusUnauthorized, r.status, r.raw)
	require.Equal(t, "NONCE_REPLAYED", r.body.Reason)

	// 两者一起丢失：重放的请求初始化新纪元，签名时间早于新纪元加余量，因此被拒绝，不会到达后端
	nonceKey := "iot:nonce:apigw:" + ak + ":" + captured.Header.Get(authn.HeaderNonce)
	n, err := e.rdb.Del(ctx, data.KeyEpoch, nonceKey).Result()
	require.NoError(t, err)
	require.Equal(t, int64(2), n, "纪元与 nonce 都存在并被删除")
	r = e.send(t, captured.Clone(ctx))
	assert.Equal(t, http.StatusUnauthorized, r.status, r.raw)
	assert.Equal(t, "SIGNATURE_EXPIRED", r.body.Reason)

	r = e.call(t, ak, nil)
	assert.Equal(t, http.StatusOK, r.status, r.raw)
}

// TestAccessKeyInvalidation：dom.iam.app.changed 失效列出的 AK 与整个租户；NATS 重连后清空缓存。
func TestAccessKeyInvalidation(t *testing.T) {
	t.Parallel()
	srv := newNATS(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(srv, "nats://"))
	e := startT3(t, "nats://"+proxy.Addr(), srv, nil)
	// 订阅经服务器确认之后 Broadcast 清空一次缓存；此后写入的条目才受广播保护
	e.waitMetric(t, 1, "iot_apigw_access_key_cache_invalidations_total", `scope="all"`)

	// 应用被禁用：iam 此后返回 NOT_FOUND；广播使缓存的 AK 失效
	ak := e.newKey()
	require.Equal(t, http.StatusOK, e.call(t, ak, nil).status)
	appID := e.ak.keys[ak].GetAppId()
	e.ak.update(func(f *akInternal) { delete(f.keys, ak) })
	assert.Equal(t, http.StatusOK, e.call(t, ak, nil).status, "失效前命中缓存")
	require.Eventually(t, func() bool {
		e.publishAppChanged(t, appID, []string{ak}, iamv1.AppChangedPayload_CHANGE_DISABLED)
		r := e.call(t, ak, nil)
		return r.status == http.StatusUnauthorized && r.body.Reason == "SIGNATURE_INVALID"
	}, 20*time.Second, 100*time.Millisecond)
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_access_key_cache_invalidations_total", `scope="keys"`), 1.0)

	// 租户关闭 open_api：app_id 为空，失效该租户全部 AK
	ak2 := e.newKey()
	require.Equal(t, http.StatusOK, e.call(t, ak2, nil).status)
	e.ak.update(func(f *akInternal) { delete(f.keys, ak2) })
	require.Eventually(t, func() bool {
		e.publishAppChanged(t, "", nil, iamv1.AppChangedPayload_CHANGE_TENANT_APPS_DISABLED)
		return e.call(t, ak2, nil).status == http.StatusUnauthorized
	}, 20*time.Second, 100*time.Millisecond)
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_access_key_cache_invalidations_total", `scope="tenant"`), 1.0)

	// NATS 重连：广播重置，清空缓存（期间可能丢失的失效消息不再影响）
	ak3 := e.newKey()
	require.Equal(t, http.StatusOK, e.call(t, ak3, nil).status)
	e.ak.update(func(f *akInternal) { delete(f.keys, ak3) })
	purged := e.metric(t, "iot_apigw_access_key_cache_invalidations_total", `scope="all"`)
	proxy.Cut()
	proxy.Restore()
	e.waitMetric(t, purged+1, "iot_apigw_access_key_cache_invalidations_total", `scope="all"`)
	r := e.call(t, ak3, nil)
	assert.Equal(t, http.StatusUnauthorized, r.status, "重连后缓存已清空，重新回源")
}

// TestAccessKeyResolveUnavailable：iam 或 KMS 故障时 503（不伪装为签名错误、不缓存）；iam 卡住时约 1s 内返回 503。
func TestAccessKeyResolveUnavailable(t *testing.T) {
	t.Parallel()
	e := startT3(t, "", "", nil)
	ak := e.newKey()
	e.ak.update(func(f *akInternal) { f.err = status.Error(codes.Unavailable, "KMS 不可用") })
	for range 2 {
		r := e.call(t, ak, nil)
		assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
		assert.Equal(t, "UNAVAILABLE", r.body.Reason)
		assert.NotEmpty(t, r.header.Get("Retry-After"))
	}
	assert.GreaterOrEqual(t, e.ak.calls(), 2, "故障结果不缓存")
	assert.GreaterOrEqual(t, e.metric(t, "iot_apigw_access_key_resolves_total", `result="unavailable"`), 2.0)

	gate := make(chan struct{})
	defer close(gate)
	e.ak.update(func(f *akInternal) { f.err, f.gate = nil, gate })
	start := time.Now()
	r := e.call(t, ak, nil)
	elapsed := time.Since(start)
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "UNAVAILABLE", r.body.Reason)
	assert.GreaterOrEqual(t, elapsed, 900*time.Millisecond)
	assert.Less(t, elapsed, 2500*time.Millisecond, "回源总预算 iam_internal.timeout（1s）")
}

// TestAccessKeyResolveFlood：随机 AK 洪泛被 akres 层（按 IP）与每副本全局令牌桶挡在 iam 之前，回源次数不超过限额；
// 已缓存的合法 AK 不受影响。
func TestAccessKeyResolveFlood(t *testing.T) {
	t.Parallel()
	e := startT3(t, "", "", func(c *conf.Config) {
		c.Gateway.TrustedProxies = []string{"127.0.0.1/32"} // 以 X-Forwarded-For 模拟多个来源 IP
		c.RateLimit.AccessKeyResolveIP = ratelimit.Limit{Rate: 1, Burst: 3, Period: time.Minute}
		c.RateLimit.AccessKeyResolveGlobal = ratelimit.Limit{Rate: 1, Burst: 6, Period: time.Minute}
	})
	legit := e.newKey()
	require.Equal(t, http.StatusOK, e.call(t, legit, map[string]string{"X-Forwarded-For": "198.51.100.1"}).status)

	statuses := map[int]int{}
	for _, ip := range []string{"203.0.113.1", "203.0.113.2", "203.0.113.3"} {
		for range 5 {
			r := e.call(t, e.randomKey(), map[string]string{"X-Forwarded-For": ip})
			statuses[r.status]++
			switch r.status {
			case http.StatusTooManyRequests:
				assert.Equal(t, "RATE_LIMITED", r.body.Reason)
				assert.NotEmpty(t, r.header.Get("Retry-After"))
			case http.StatusServiceUnavailable:
				assert.Equal(t, "UNAVAILABLE", r.body.Reason)
				assert.NotEmpty(t, r.header.Get("Retry-After"))
			default:
				assert.Equal(t, http.StatusUnauthorized, r.status, r.raw)
			}
		}
		r := e.call(t, legit, map[string]string{"X-Forwarded-For": ip})
		assert.Equal(t, http.StatusOK, r.status, "缓存命中的合法 AK 不受洪泛影响")
	}
	assert.LessOrEqual(t, e.ak.calls(), 6, "回源次数不超过全局令牌桶突发")
	assert.Positive(t, statuses[http.StatusTooManyRequests], "超过 akres 层的请求得到 429")
	assert.Positive(t, statuses[http.StatusServiceUnavailable], "超过全局限额的请求得到 503")
	assert.Positive(t, e.metric(t, "iot_apigw_access_key_resolves_total", `result="throttled"`))
	assert.Positive(t, e.metric(t, "iot_ratelimit_requests_total", `limiter="apigw_akres"`, `result="limited"`))
	// akres 层的 429 属于限流结果，不计入认证结果；unavailable 只来自全局令牌桶的 503
	assert.Equal(t, float64(statuses[http.StatusServiceUnavailable]),
		e.metric(t, "iot_apigw_auth_requests_total", `auth="aksk"`, `result="unavailable"`))
}
