//go:build integration

package server

import (
	"context"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// T4 的装配集成测试（设计第 16、18 节）：真实的限流层与幂等（Valkey 独占逻辑库）、bufconn 上可编程的假 iam；状态判定以
// passGuard 替换（不依赖租户状态表）。

// limitsIAM 是假 iam：匿名的 Login 与 RefreshToken，ListUsers，可编程的 CreateUser（默认回显并生成随机资源名，
// 回放与再次执行可区分），以及响应含 SK 的 CreateAccessKey（不可回放的路由）。
type limitsIAM struct {
	iamv1.UnimplementedAuthServiceServer
	iamv1.UnimplementedUserServiceServer
	iamv1.UnimplementedAppServiceServer
	mu      sync.Mutex
	creates int
	keys    int
	handle  func(ctx context.Context, n int) error // 非 nil 时在 CreateUser 返回前调用，n 为第几次调用
}

func (f *limitsIAM) Login(context.Context, *iamv1.LoginRequest) (*iamv1.LoginResponse, error) {
	return &iamv1.LoginResponse{}, nil
}

func (f *limitsIAM) RefreshToken(context.Context, *iamv1.RefreshTokenRequest) (*iamv1.RefreshTokenResponse, error) {
	return &iamv1.RefreshTokenResponse{}, nil
}

func (f *limitsIAM) ListUsers(context.Context, *iamv1.ListUsersRequest) (*iamv1.ListUsersResponse, error) {
	return &iamv1.ListUsersResponse{}, nil
}

func (f *limitsIAM) CreateUser(ctx context.Context, req *iamv1.CreateUserRequest) (*iamv1.User, error) {
	f.mu.Lock()
	f.creates++
	n, h := f.creates, f.handle
	f.mu.Unlock()
	if h != nil {
		if err := h(ctx, n); err != nil {
			return nil, err
		}
	}
	u := req.GetUser()
	return &iamv1.User{Name: "users/" + idgen.NewString(), Username: u.GetUsername(), DisplayName: u.GetDisplayName()}, nil
}

func (f *limitsIAM) CreateAccessKey(context.Context, *iamv1.CreateAccessKeyRequest) (*iamv1.AccessKey, error) {
	f.mu.Lock()
	f.keys++
	f.mu.Unlock()
	return &iamv1.AccessKey{Name: "apps/a/accessKeys/k", SecretAccessKey: "sk-idem-it-secret-value"}, nil
}

func (f *limitsIAM) setHandle(h func(ctx context.Context, n int) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handle = h
}

func (f *limitsIAM) counts() (creates, keys int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.creates, f.keys
}

// limitsEnv 是运行中的 apigw（真实的限流与幂等装配）与假 iam；后端的 bufconn 监听可停止与重建（请求未发出的用例）。
type limitsEnv struct {
	*env
	iam *limitsIAM
	rdb *redis.Client
	lis atomic.Pointer[bufconn.Listener]
	mu  sync.Mutex
	gs  *grpc.Server
}

// startBackend 在新的 bufconn 监听上启动假 iam（替换已停止的后端）。
func (e *limitsEnv) startBackend(t *testing.T) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	iamv1.RegisterAuthServiceServer(gs, e.iam)
	iamv1.RegisterUserServiceServer(gs, e.iam)
	iamv1.RegisterAppServiceServer(gs, e.iam)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	e.lis.Store(lis)
	e.mu.Lock()
	e.gs = gs
	e.mu.Unlock()
}

// stopBackend 停止假 iam（不发 GOAWAY）：客户端察觉旧连接关闭后，之后的调用在建立连接时失败，请求不会写出。
func (e *limitsEnv) stopBackend() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gs.Stop()
}

// startLimits 启动 apigw：Valkey 使用独占逻辑库（valkeyAddr 非空时改用该地址），mutate 调整配置。
func startLimits(t *testing.T, valkeyAddr string, mutate func(*conf.Config)) *limitsEnv {
	t.Helper()
	e := &limitsEnv{iam: &limitsIAM{}}
	e.startBackend(t)
	jw := newJWKS(t)
	gen, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	gwKey, err := authn.NewSigningKey("apigwdev1", gen.PrivateKey)
	require.NoError(t, err)
	gwKeys, err := authn.NewKeySet(&gwKey)
	require.NoError(t, err)
	pem, err := gwKey.MarshalPEM()
	require.NoError(t, err)
	users, err := authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), jw.keys, clock.Real(), idgen.V7{})
	require.NoError(t, err)

	cfg := testConfig(jw.srv.URL+"/.well-known/jwks.json", string(pem))
	if valkeyAddr != "" {
		cfg.Cache.Addrs = []string{valkeyAddr}
	} else {
		cfg.Cache.DB = allocDB(t)
		e.rdb = redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password, DB: cfg.Cache.DB})
		t.Cleanup(func() { _ = e.rdb.Close() })
	}
	if mutate != nil {
		mutate(&cfg)
	}
	require.NoError(t, cfg.Validate())
	logs := &syncBuffer{}
	ro := registerOptions{
		dialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return e.lis.Load().DialContext(ctx)
		})},
		stages: func(s *stages) { s.userGuard = passGuard{} },
	}
	ctx, cancel := context.WithCancel(context.Background())
	h, err := newWith(ctx, &cfg, ro, app.WithLogWriter(logs), app.WithoutDefaultLogger())
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Error("apigw 未在 30 秒内退出")
		}
	})
	e.env = &env{cfg: &cfg, handle: h, jwks: jw, users: users, gwKeys: gwKeys, logs: logs}
	require.Eventually(t, func() bool { return h.AdminAddr() != "" }, 10*time.Second, 20*time.Millisecond)
	e.baseURL = "http://" + h.HTTPAddr()
	require.Eventually(t, e.ready, 10*time.Second, 20*time.Millisecond, "apigw 未就绪")
	return e
}

// authFor 返回租户 tenant 中一个新用户的 Authorization 头。
func (e *limitsEnv) authFor(t *testing.T, tenant string) map[string]string {
	t.Helper()
	tok, _, err := e.users.Issue(authn.UserClaims{
		Subject: idgen.NewString(), TenantID: tenant, SessionID: idgen.NewString(), Roles: []string{"r"},
	})
	require.NoError(t, err)
	return map[string]string{"Authorization": "Bearer " + tok}
}

// metric 返回 /metrics 中名为 name、包含全部 labels 片段的序列之和。
func (e *limitsEnv) metric(t *testing.T, name string, labels ...string) float64 {
	t.Helper()
	return (&t2Env{env: e.env}).metric(t, name, labels...)
}

// detail 返回统一错误体 ErrorInfo 中 metadata 的 key。
func detail(r reply, key string) string {
	for _, d := range r.body.Details {
		m, _ := d.(map[string]any)
		md, _ := m["metadata"].(map[string]any)
		if v, ok := md[key].(string); ok {
			return v
		}
	}
	return ""
}

const createBody = `{"username":"alice","displayName":"Alice"}`

func withKey(auth map[string]string, key string) map[string]string {
	return merge(auth, map[string]string{"Idempotency-Key": key})
}

// TestIdempotencyReplay：首次执行、重复请求回放首次的原始响应（Idempotent-Replayed: true）、内容不同 400、不同主体互不影响；
// GET 与匿名路由忽略 Idempotency-Key。
func TestIdempotencyReplay(t *testing.T) {
	t.Parallel()
	e := startLimits(t, "", nil)
	tenant := idgen.NewString()
	h := withKey(e.authFor(t, tenant), "create-1")
	first := e.do(t, http.MethodPost, usersPath, createBody, h)
	require.Equal(t, http.StatusOK, first.status, first.raw)
	assert.Empty(t, first.header.Get("Idempotent-Replayed"))

	again := e.do(t, http.MethodPost, usersPath, createBody, h)
	require.Equal(t, http.StatusOK, again.status, again.raw)
	assert.Equal(t, "true", again.header.Get("Idempotent-Replayed"))
	assert.Equal(t, first.raw, again.raw, "回放首次请求的原始字节")
	assert.Equal(t, "application/json", again.header.Get("Content-Type"))

	reused := e.do(t, http.MethodPost, usersPath, `{"username":"bob"}`, h)
	assert.Equal(t, http.StatusBadRequest, reused.status, reused.raw)
	assert.Equal(t, "IDEMPOTENCY_KEY_REUSED", reused.body.Reason)
	assert.Equal(t, "apigw.iot", reused.body.Details[0].(map[string]any)["domain"])

	other := e.do(t, http.MethodPost, usersPath, createBody, withKey(e.authFor(t, tenant), "create-1"))
	require.Equal(t, http.StatusOK, other.status, other.raw)
	assert.Empty(t, other.header.Get("Idempotent-Replayed"), "不同用户使用同一个键互不影响")
	assert.NotEqual(t, first.raw, other.raw)
	creates, _ := e.iam.counts()
	assert.Equal(t, 2, creates)

	for range 2 {
		r := e.do(t, http.MethodGet, usersPath, "", h)
		require.Equal(t, http.StatusOK, r.status, r.raw)
		assert.Empty(t, r.header.Get("Idempotent-Replayed"), "GET 忽略 Idempotency-Key")
		r = e.do(t, http.MethodPost, "/api/v1/auth:login", `{}`, map[string]string{"Idempotency-Key": "login-1"})
		require.Equal(t, http.StatusOK, r.status, r.raw)
		assert.Empty(t, r.header.Get("Idempotent-Replayed"), "匿名路由忽略 Idempotency-Key")
	}
	invalid := e.do(t, http.MethodPost, usersPath, createBody, withKey(e.authFor(t, tenant), "bad key"))
	assert.Equal(t, http.StatusBadRequest, invalid.status, invalid.raw)
	assert.Equal(t, "INVALID_ARGUMENT", invalid.body.Reason)
	assert.Equal(t, "Idempotency-Key", detail(invalid, "header"))

	m := "iot_apigw_idempotency_requests_total"
	assert.Equal(t, 2.0, e.metric(t, m, `result="acquired"`))
	assert.Equal(t, 1.0, e.metric(t, m, `result="replayed"`))
	assert.Equal(t, 1.0, e.metric(t, m, `result="mismatch"`))
	require.Eventually(t, func() bool { return strings.Contains(e.logs.String(), `"idempotency":"replayed"`) },
		5*time.Second, 20*time.Millisecond, "访问日志标记回放")
}

// TestIdempotencyConflicts：首次请求仍在处理时 409 in_progress（Retry-After 1）；响应含 SECRET 字段的路由只记已完成，
// 重复请求 409 completed_not_replayable，SK 不写入 Valkey。
func TestIdempotencyConflicts(t *testing.T) {
	t.Parallel()
	e := startLimits(t, "", nil)
	h := withKey(e.authFor(t, idgen.NewString()), "k-progress")
	gate := make(chan struct{})
	e.iam.setHandle(func(ctx context.Context, _ int) error {
		select {
		case <-gate:
		case <-ctx.Done():
		}
		return nil
	})
	first := make(chan reply, 1)
	go func() { first <- e.do(t, http.MethodPost, usersPath, createBody, h) }()
	require.Eventually(t, func() bool { c, _ := e.iam.counts(); return c == 1 }, 5*time.Second, 10*time.Millisecond)
	r := e.do(t, http.MethodPost, usersPath, createBody, h)
	assert.Equal(t, http.StatusConflict, r.status, r.raw)
	assert.Equal(t, "CONFLICT", r.body.Reason)
	assert.Equal(t, "in_progress", detail(r, "idempotency_state"))
	assert.Equal(t, "1", r.header.Get("Retry-After"))
	close(gate)
	require.Equal(t, http.StatusOK, (<-first).status)
	r = e.do(t, http.MethodPost, usersPath, createBody, h)
	assert.Equal(t, "true", r.header.Get("Idempotent-Replayed"))

	keyPath := "/api/v1/apps/" + idgen.NewString() + "/accessKeys"
	kh := withKey(e.authFor(t, idgen.NewString()), "k-secret")
	r = e.do(t, http.MethodPost, keyPath, `{}`, kh)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, "sk-idem-it-secret-value", "首次响应照常返回 SK")
	r = e.do(t, http.MethodPost, keyPath, `{}`, kh)
	assert.Equal(t, http.StatusConflict, r.status, r.raw)
	assert.Equal(t, "completed_not_replayable", detail(r, "idempotency_state"))
	_, keys := e.iam.counts()
	assert.Equal(t, 1, keys, "不可回放的路由同样至多执行一次")
	ctx := context.Background()
	for _, k := range e.rdb.Keys(ctx, "iot:apigw:idem:*").Val() {
		for f, v := range e.rdb.HGetAll(ctx, k).Val() {
			assert.NotContains(t, v, "sk-idem-it-secret-value", "%s 的字段 %s", k, f)
		}
	}
	m := "iot_apigw_idempotency_requests_total"
	assert.Equal(t, 1.0, e.metric(t, m, `result="in_progress"`))
	assert.Equal(t, 1.0, e.metric(t, m, `result="not_replayable"`))
}

// TestIdempotencyOutcomes：后端超时 → 结果未知（重复请求 409 outcome_unknown，不再转发）；后端明确返回 UNAVAILABLE 与
// 请求未发出的 UNAVAILABLE → 释放（同一键重试照常执行）。
func TestIdempotencyOutcomes(t *testing.T) {
	t.Parallel()
	e := startLimits(t, "", func(c *conf.Config) { c.Gateway.RequestTimeout = time.Second })
	auth := e.authFor(t, idgen.NewString())

	// 后端阻塞到截止时间：504，记录为结果未知
	e.iam.setHandle(func(ctx context.Context, _ int) error { <-ctx.Done(); return ctx.Err() })
	h := withKey(auth, "k-timeout")
	r := e.do(t, http.MethodPost, usersPath, createBody, h)
	require.Equal(t, http.StatusGatewayTimeout, r.status, r.raw)
	assert.Equal(t, "TIMEOUT", r.body.Reason)
	e.iam.setHandle(nil)
	r = e.do(t, http.MethodPost, usersPath, createBody, h)
	assert.Equal(t, http.StatusConflict, r.status, r.raw)
	assert.Equal(t, "outcome_unknown", detail(r, "idempotency_state"))
	creates, _ := e.iam.counts()
	assert.Equal(t, 1, creates, "结果未知时不再转发")

	// 后端明确返回 UNAVAILABLE（事务已回滚）：释放，重试照常执行
	e.iam.setHandle(func(_ context.Context, n int) error {
		if n == 2 {
			return status.Error(codes.Unavailable, "busy")
		}
		return nil
	})
	h = withKey(auth, "k-unavailable")
	r = e.do(t, http.MethodPost, usersPath, createBody, h)
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	r = e.do(t, http.MethodPost, usersPath, createBody, h)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Empty(t, r.header.Get("Idempotent-Replayed"))
	creates, _ = e.iam.counts()
	assert.Equal(t, 3, creates)

	// 后端不可达，请求未写出：释放；后端恢复后同一键重试执行一次
	e.stopBackend()
	// Stop 不发 GOAWAY，客户端读到 EOF 之前在旧连接上发起的调用仍会写出请求（OutPayload）；先等一次失败的调用（不带键的
	// GET 走同一连接，不经过幂等），确认旧连接已关闭
	require.Eventually(t, func() bool {
		return e.do(t, http.MethodGet, usersPath, "", auth).status == http.StatusServiceUnavailable
	}, 5*time.Second, 10*time.Millisecond, "旧连接已关闭")
	h = withKey(auth, "k-unsent")
	r = e.do(t, http.MethodPost, usersPath, createBody, h)
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "UNAVAILABLE", r.body.Reason)
	e.startBackend(t)
	require.Eventually(t, func() bool {
		return e.do(t, http.MethodPost, usersPath, createBody, h).status == http.StatusOK
	}, 15*time.Second, 50*time.Millisecond, "后端恢复后同一键可重试")
	creates, _ = e.iam.counts()
	assert.Equal(t, 4, creates, "请求未发出时后端没有执行")
	r = e.do(t, http.MethodPost, usersPath, createBody, h)
	assert.Equal(t, "true", r.header.Get("Idempotent-Replayed"))

	m := "iot_apigw_idempotency_requests_total"
	assert.Equal(t, 1.0, e.metric(t, m, `result="unknown"`))
	assert.Equal(t, 1.0, e.metric(t, m, `result="outcome_unknown"`))
	assert.GreaterOrEqual(t, e.metric(t, m, `result="released"`), 2.0)
	assert.Zero(t, e.metric(t, m, `result="record_failed"`))
}

// TestIdempotencyClientDisconnect：客户端断开不取消后端调用，后端完成后照常写入记录，客户端带同一键重试得到回放。
func TestIdempotencyClientDisconnect(t *testing.T) {
	t.Parallel()
	e := startLimits(t, "", nil)
	gate := make(chan struct{})
	entered := make(chan context.Context, 1)
	e.iam.setHandle(func(ctx context.Context, _ int) error {
		entered <- ctx
		select {
		case <-gate:
		case <-ctx.Done():
		}
		return ctx.Err() // 后端被取消时不产生成功记录，回放与计数断言同样失败
	})
	h := withKey(e.authFor(t, idgen.NewString()), "k-disconnect")
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+usersPath, strings.NewReader(createBody))
	require.NoError(t, err)
	for k, v := range h {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json") // 与重试一致：Content-Type 属于请求摘要
	clientDone := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		clientDone <- err
	}()
	bctx := <-entered
	cancel()
	require.Error(t, <-clientDone, "客户端已断开")
	// apigw 察觉 TCP 关闭后，若转发未与客户端解耦，会经 gRPC 把取消传到后端；等待窗口覆盖这两跳
	require.Never(t, func() bool { return bctx.Err() != nil }, 500*time.Millisecond, 10*time.Millisecond,
		"客户端断开不取消后端调用")
	close(gate)

	var r reply
	require.Eventually(t, func() bool {
		r = e.do(t, http.MethodPost, usersPath, createBody, h)
		return r.status == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond, "重试得到回放：%d %s", r.status, r.raw)
	assert.Equal(t, "true", r.header.Get("Idempotent-Replayed"))
	creates, _ := e.iam.counts()
	assert.Equal(t, 1, creates)
}

// budgetEnv 是幂等预算用例的环境：补充间隔 = TTL / 预算 KiB，租户约 253s/KiB、全局约 15.8s/KiB，远大于测试中可能的停顿
// （取 conf.Validate 接受的极值），耗尽后在断言之前不会补回 1 KiB。
type budgetEnv struct {
	*limitsEnv
	gcra                 *ratelimit.Valkey
	tenantKiB, globalKiB int
}

func startBudget(t *testing.T) *budgetEnv {
	t.Helper()
	e := startLimits(t, "", func(c *conf.Config) {
		c.Idempotency.TTL = 72 * time.Hour
		c.Idempotency.TenantBudget = conf.MiB
		c.Idempotency.GlobalBudget = 16 * conf.MiB
	})
	ic := e.cfg.Idempotency
	return &budgetEnv{
		limitsEnv: e, gcra: ratelimit.NewValkey(e.rdb, ratelimit.WithKeyPrefix(data.RateLimitKeyPrefix)),
		tenantKiB: int(ic.TenantBudget / 1024), globalKiB: int(ic.GlobalBudget / 1024),
	}
}

func (e *budgetEnv) limit(kib int) ratelimit.Limit {
	return ratelimit.Limit{Rate: kib, Burst: kib, Period: e.cfg.Idempotency.TTL}
}

// used 返回 key 已用的 KiB（n = 0 查询，不消耗）。
func (e *budgetEnv) used(t *testing.T, key string, kib int) int {
	t.Helper()
	res, err := e.gcra.AllowN(context.Background(), key, e.limit(kib), 0)
	require.NoError(t, err)
	return kib - res.Remaining
}

// exhaust 扣光 key 的剩余额度。
func (e *budgetEnv) exhaust(t *testing.T, key string, kib int) {
	t.Helper()
	ctx := context.Background()
	res, err := e.gcra.AllowN(ctx, key, e.limit(kib), 0)
	require.NoError(t, err)
	res, err = e.gcra.AllowN(ctx, key, e.limit(kib), res.Remaining)
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

// TestIdempotencyBudget：complete 按记录实际大小扣减两级预算；租户预算耗尽 → 429（quota_exhausted）且不转发，其他租户
// 不受影响；全局预算耗尽 → 全部租户 429。
func TestIdempotencyBudget(t *testing.T) {
	t.Parallel()
	t.Run("租户预算", func(t *testing.T) {
		t.Parallel()
		testTenantBudget(t, startBudget(t))
	})
	t.Run("全局预算耗尽", func(t *testing.T) {
		t.Parallel()
		// 独立环境：全局键是新的，exhaust 之后没有残余的小数额度，补回 1 KiB 需要完整的 15.8 秒
		e := startBudget(t)
		e.exhaust(t, data.IdempotencyBudgetGlobalKey, e.globalKiB)
		r := e.do(t, http.MethodPost, usersPath, createBody, withKey(e.authFor(t, idgen.NewString()), "k-global"))
		assert.Equal(t, http.StatusTooManyRequests, r.status, r.raw)
		assert.Equal(t, "quota_exhausted", detail(r, "idempotency_state"))
		creates, _ := e.iam.counts()
		assert.Zero(t, creates, "预算耗尽时不转发")
		assert.Equal(t, 1.0, e.metric(t, "iot_apigw_idempotency_requests_total", `result="over_quota"`))
	})
}

func testTenantBudget(t *testing.T, e *budgetEnv) {
	t.Helper()
	tenantKiB, globalKiB := e.tenantKiB, e.globalKiB
	used := func(key string, kib int) int { return e.used(t, key, kib) }

	// 按实际大小扣费：记录字节 = 响应体 + Content-Type + 固定开销（256），按 KiB 向上取整
	a := idgen.New()
	body := `{"username":"alice","displayName":"` + strings.Repeat("x", 3000) + `"}`
	r := e.do(t, http.MethodPost, usersPath, body, withKey(e.authFor(t, a.String()), "k-size"))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	want := int(math.Ceil(float64(len(r.raw)+len("application/json")+256) / 1024))
	assert.Greater(t, want, 1)
	assert.InDelta(t, want, used(data.IdempotencyBudgetTenantKey(idgen.Compact(a)), tenantKiB), 1)
	assert.InDelta(t, want, used(data.IdempotencyBudgetGlobalKey, globalKiB), 1)

	// 租户预算耗尽
	b := idgen.New()
	e.exhaust(t, data.IdempotencyBudgetTenantKey(idgen.Compact(b)), tenantKiB)
	creates, _ := e.iam.counts()
	r = e.do(t, http.MethodPost, usersPath, createBody, withKey(e.authFor(t, b.String()), "k-quota"))
	assert.Equal(t, http.StatusTooManyRequests, r.status, r.raw)
	assert.Equal(t, "RATE_LIMITED", r.body.Reason)
	assert.Equal(t, "quota_exhausted", detail(r, "idempotency_state"))
	assert.NotEmpty(t, r.header.Get("Retry-After"))
	after, _ := e.iam.counts()
	assert.Equal(t, creates, after, "预算耗尽时不转发")
	r = e.do(t, http.MethodPost, usersPath, createBody, withKey(e.authFor(t, a.String()), "k-other"))
	assert.Equal(t, http.StatusOK, r.status, "其他租户不受影响")
	r = e.do(t, http.MethodPost, usersPath, createBody, e.authFor(t, b.String()))
	assert.Equal(t, http.StatusOK, r.status, "不带 Idempotency-Key 的请求不受幂等预算约束")
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_idempotency_requests_total", `result="over_quota"`))
}

// TestRateLimitLayers：用户层、租户层与 IP 层超限返回 429 RATE_LIMITED 与 Retry-After，按层计数。
func TestRateLimitLayers(t *testing.T) {
	t.Parallel()
	e := startLimits(t, "", func(c *conf.Config) {
		c.Gateway.TrustedProxies = []string{"127.0.0.1/32"} // 以 X-Forwarded-For 区分来源 IP
		c.RateLimit.User = ratelimit.Limit{Rate: 1, Burst: 2, Period: time.Minute}
		c.RateLimit.Tenant = ratelimit.Limit{Rate: 1, Burst: 3, Period: time.Minute}
		c.RateLimit.IP = ratelimit.Limit{Rate: 1, Burst: 5, Period: time.Minute}
	})
	tenant := idgen.NewString()
	ip := func(addr string, h map[string]string) map[string]string {
		return merge(h, map[string]string{"X-Forwarded-For": addr})
	}
	alice := e.authFor(t, tenant)
	for range 2 {
		r := e.do(t, http.MethodGet, usersPath, "", ip("198.51.100.1", alice))
		require.Equal(t, http.StatusOK, r.status, r.raw)
	}
	r := e.do(t, http.MethodGet, usersPath, "", ip("198.51.100.1", alice))
	assert.Equal(t, http.StatusTooManyRequests, r.status, "用户层")
	assert.Equal(t, "RATE_LIMITED", r.body.Reason)
	assert.NotEmpty(t, detail(r, "retry_after_ms"))
	assert.NotEmpty(t, r.header.Get("Retry-After"))
	r = e.do(t, http.MethodGet, usersPath, "", ip("198.51.100.1", e.authFor(t, tenant)))
	assert.Equal(t, http.StatusTooManyRequests, r.status, "租户层（被用户层拒绝的请求在租户层已计数）")
	r = e.do(t, http.MethodGet, usersPath, "", ip("198.51.100.1", e.authFor(t, idgen.NewString())))
	assert.Equal(t, http.StatusOK, r.status, "其他租户不受影响")
	m := "iot_ratelimit_requests_total"
	assert.Equal(t, 1.0, e.metric(t, m, `limiter="apigw_user"`, `result="limited"`))
	assert.Equal(t, 1.0, e.metric(t, m, `limiter="apigw_tenant"`, `result="limited"`))

	// IP 层覆盖全部北向请求（含 JWKS 与不存在的路径），认证之前判定
	for range 5 {
		r = e.do(t, http.MethodGet, "/.well-known/jwks.json", "", ip("203.0.113.5", nil))
		require.Equal(t, http.StatusOK, r.status, r.raw)
	}
	for _, p := range []string{"/.well-known/jwks.json", "/no-such-path", usersPath} {
		r = e.do(t, http.MethodGet, p, "", ip("203.0.113.5", nil))
		assert.Equal(t, http.StatusTooManyRequests, r.status, p)
		assert.NotEmpty(t, r.header.Get("Retry-After"), p)
	}
	assert.Equal(t, 3.0, e.metric(t, m, `limiter="apigw_ip"`, `result="limited"`))
	assert.Zero(t, e.metric(t, "iot_apigw_ratelimit_fallbacks_total"), "Valkey 正常时不降级")
}

// RefreshToken 是 T4 用例需要的最小实现（同包为 T1 的假 iam 补方法）：匿名刷新，返回空响应。
func (f *fakeIAM) RefreshToken(ctx context.Context, _ *iamv1.RefreshTokenRequest) (*iamv1.RefreshTokenResponse, error) {
	f.record(ctx, "RefreshToken")
	return &iamv1.RefreshTokenResponse{}, nil
}

// TestAnonymousLimits：默认额度下，纪元重置后同一 IP 的 100 个会话各自完成「旧令牌请求得到 401 TOKEN_REFRESH_REQUIRED →
// 刷新 → 新令牌重试」，三个请求在 IP 层与刷新桶上叠加的额度足够，且 Login 照常；刷新桶与登录桶分别计数，一个用尽不影响
// 另一个。
func TestAnonymousLimits(t *testing.T) {
	t.Parallel()
	t.Run("默认额度", func(t *testing.T) {
		t.Parallel()
		// 真实的纪元判定与默认限流额度；准备阶段的轮询经 X-Forwarded-For 来自另一个 IP，下面 300 个请求在 127.0.0.1 的
		// IP 层从满额突发开始计数
		e := startT2(t, t2Options{mutate: func(c *conf.Config) { c.Gateway.TrustedProxies = []string{"127.0.0.1/32"} }})
		prep := func(h map[string]string) map[string]string {
			return merge(h, map[string]string{"X-Forwarded-For": "198.51.100.20"})
		}
		ctx := context.Background()
		home := idgen.New()
		e.internal.set(home, iamv1.Tenant_STATE_ACTIVE, 1)
		ids := make([]ident, 100) // 每个会话是不同的用户，用户层突发不影响结果
		for i := range ids {
			ids[i] = newIdent(home)
		}
		e.eventually(t, usersPath, prep(e.auth(t, ids[0])), http.StatusOK, "")
		e.waitDurable(t, durableTenantStates)

		// 重置纪元，确认新纪元已生效
		require.NoError(t, e.rdb.Del(ctx, data.KeyEpoch).Err())
		e.eventually(t, usersPath, prep(e.authWith(t, e.past, ids[0])), http.StatusUnauthorized, "TOKEN_REFRESH_REQUIRED")
		before := e.metric(t, "iot_ratelimit_requests_total", `result="limited"`)

		for i, id := range ids {
			r := e.do(t, http.MethodGet, usersPath, "", e.authWith(t, e.past, id))
			require.Equal(t, http.StatusUnauthorized, r.status, "第 %d 个会话的旧令牌：%s", i+1, r.raw)
			require.Equal(t, "TOKEN_REFRESH_REQUIRED", r.body.Reason)
			r = e.do(t, http.MethodPost, "/api/v1/auth:refreshToken", `{"refreshToken":"rt-`+idgen.NewString()+`"}`, nil)
			require.Equal(t, http.StatusOK, r.status, "第 %d 个会话刷新：%s", i+1, r.raw)
			r = e.do(t, http.MethodGet, usersPath, "", e.auth(t, id))
			require.Equal(t, http.StatusOK, r.status, "第 %d 个会话重试：%s", i+1, r.raw)
		}
		r := e.do(t, http.MethodPost, "/api/v1/auth:login", `{}`, nil)
		require.Equal(t, http.StatusOK, r.status, r.raw)
		assert.Equal(t, before, e.metric(t, "iot_ratelimit_requests_total", `result="limited"`), "没有请求被限流")
	})
	t.Run("两个桶分别计数", func(t *testing.T) {
		t.Parallel()
		e := startLimits(t, "", func(c *conf.Config) {
			c.Gateway.TrustedProxies = []string{"127.0.0.1/32"}
			c.RateLimit.AnonymousIP = ratelimit.Limit{Rate: 1, Burst: 2, Period: time.Minute}
			c.RateLimit.AnonymousRefreshIP = ratelimit.Limit{Rate: 1, Burst: 3, Period: time.Minute}
		})
		call := func(path, addr string) int {
			return e.do(t, http.MethodPost, path, `{}`, map[string]string{"X-Forwarded-For": addr}).status
		}
		const login, refresh = "/api/v1/auth:login", "/api/v1/auth:refreshToken"
		// IP A：刷新桶用尽，Login 不受影响
		for range 3 {
			require.Equal(t, http.StatusOK, call(refresh, "198.51.100.10"))
		}
		assert.Equal(t, http.StatusTooManyRequests, call(refresh, "198.51.100.10"))
		assert.Equal(t, http.StatusOK, call(login, "198.51.100.10"))
		// IP B：登录桶用尽，刷新不受影响
		for range 2 {
			require.Equal(t, http.StatusOK, call(login, "198.51.100.11"))
		}
		assert.Equal(t, http.StatusTooManyRequests, call(login, "198.51.100.11"))
		assert.Equal(t, http.StatusOK, call(refresh, "198.51.100.11"))
		m := "iot_ratelimit_requests_total"
		assert.Equal(t, 1.0, e.metric(t, m, `limiter="apigw_anon_refresh"`, `result="limited"`))
		assert.Equal(t, 1.0, e.metric(t, m, `limiter="apigw_anon"`, `result="limited"`))
	})
}

// TestLimitsValkeyDown：Valkey 不可用时限流降级到进程内并计数（匿名路由可用），带 Idempotency-Key 的请求 503 且不转发。
func TestLimitsValkeyDown(t *testing.T) {
	t.Parallel()
	e := startLimits(t, unreachableAddr, nil)
	r := e.do(t, http.MethodPost, "/api/v1/auth:login", `{}`, nil)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	auth := e.authFor(t, idgen.NewString())
	r = e.do(t, http.MethodPost, usersPath, createBody, auth)
	require.Equal(t, http.StatusOK, r.status, "不带 Idempotency-Key 的已认证请求只经过降级的限流")
	r = e.do(t, http.MethodPost, usersPath, createBody, withKey(auth, "k-down"))
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "UNAVAILABLE", r.body.Reason)
	creates, _ := e.iam.counts()
	assert.Equal(t, 1, creates, "幂等存储不可用时不转发")

	m := "iot_apigw_ratelimit_fallbacks_total"
	for _, l := range []string{"apigw_ip", "apigw_anon", "apigw_tenant", "apigw_user"} {
		assert.Positive(t, e.metric(t, m, `limiter="`+l+`"`), l)
	}
	assert.Equal(t, 1.0, e.metric(t, "iot_apigw_idempotency_requests_total", `result="unavailable"`))
	assert.Positive(t, e.metric(t, "iot_apigw_state_store_errors_total", `op="read"`))
}

// TestAppRateLimit：应用层按 App.rate_limit（以秒为周期）限流，未设置时取 ratelimit.app_default；超限 429 + Retry-After。
func TestAppRateLimit(t *testing.T) {
	t.Parallel()
	e := startT3(t, "", "", func(c *conf.Config) {
		c.RateLimit.AppDefault = ratelimit.Limit{Rate: 1, Burst: 2, Period: time.Minute}
	})
	byDefault := e.newKey()
	for range 2 {
		r := e.call(t, byDefault, nil)
		require.Equal(t, http.StatusOK, r.status, r.raw)
	}
	r := e.call(t, byDefault, nil)
	assert.Equal(t, http.StatusTooManyRequests, r.status, r.raw)
	assert.Equal(t, "RATE_LIMITED", r.body.Reason)
	assert.NotEmpty(t, r.header.Get("Retry-After"))

	// 应用自己的 rate_limit（每秒 1 次、突发 5）优先于默认值；突发内必放行，之后持续请求必然出现 429（不依赖请求耗时：
	// 突发之后第 k 次放行要求距第一次调用至少 k 秒，50 次都不触发 429 需要每次约 1 秒）
	own := e.newKey()
	e.ak.update(func(f *akInternal) { f.keys[own].RateLimit = &iamv1.App_RateLimit{RequestsPerSecond: 1, Burst: 5} })
	for i := range 5 {
		r := e.call(t, own, nil)
		require.Equal(t, http.StatusOK, r.status, "突发 5 次之内放行（第 %d 次）：%s", i+1, r.raw)
	}
	var limited reply
	for range 50 {
		if limited = e.call(t, own, nil); limited.status == http.StatusTooManyRequests {
			break
		}
	}
	require.Equal(t, http.StatusTooManyRequests, limited.status, "超过突发后 429")
	assert.Equal(t, "RATE_LIMITED", limited.body.Reason)
	assert.Positive(t, e.metric(t, "iot_ratelimit_requests_total", `limiter="apigw_app"`, `result="limited"`))
}
