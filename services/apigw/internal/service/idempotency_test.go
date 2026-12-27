package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// idemBackend 是可编程的 Echo 后端：err 非 nil 时返回该错误；gate 非 nil 时先上报 ctx，再阻塞到关闭或 ctx 结束；size 大于 0
// 时响应消息为 size 个字节（否则回显请求消息）。
type idemBackend struct {
	testingv1.UnimplementedEchoServiceServer
	mu      sync.Mutex
	bodies  []string
	err     error
	gate    chan struct{}
	entered chan context.Context
	size    int
}

func (b *idemBackend) Echo(ctx context.Context, req *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	b.mu.Lock()
	b.bodies = append(b.bodies, req.GetMessage())
	gate, err, size := b.gate, b.err, b.size
	b.mu.Unlock()
	if gate != nil {
		b.entered <- ctx
		select {
		case <-gate:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	if err != nil {
		return nil, err
	}
	if size > 0 {
		return &testingv1.EchoResponse{Message: strings.Repeat("x", size)}, nil
	}
	return &testingv1.EchoResponse{Message: req.GetMessage()}, nil
}

func (b *idemBackend) PublicEcho(_ context.Context, req *testingv1.PublicEchoRequest,
) (*testingv1.PublicEchoResponse, error) {
	return &testingv1.PublicEchoResponse{Message: req.GetMessage()}, nil
}

// echoHi 是 Echo 对消息 hi 的 JSON 响应（零值字段照常输出）。
const echoHi = `{"message":"hi","principalId":"","tenantId":""}`

func (b *idemBackend) calls() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.bodies...)
}

// fakeIdempotency 是幂等用例的测试替身：记录 Begin / Finish 的参数，按配置返回占位、回放或错误。
type fakeIdempotency struct {
	mu          sync.Mutex
	begins      []biz.IdempotencyRequest
	outcomes    []biz.IdempotencyOutcome
	beginErr    error
	beginResult string
	replay      *biz.StoredResponse
	finishErr   error
	finished    chan struct{}
}

func newFakeIdempotency() *fakeIdempotency { return &fakeIdempotency{finished: make(chan struct{}, 8)} }

func (f *fakeIdempotency) Begin(_ context.Context, req biz.IdempotencyRequest,
) (*biz.IdempotencyTicket, *biz.StoredResponse, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.begins = append(f.begins, req)
	if f.beginErr != nil || f.replay != nil {
		return nil, f.replay, f.beginResult, f.beginErr
	}
	return &biz.IdempotencyTicket{}, nil, biz.IdempotencyAcquired, nil
}

func (f *fakeIdempotency) Finish(ctx context.Context, _ *biz.IdempotencyTicket, o biz.IdempotencyOutcome,
) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ctx.Err() != nil {
		return "", errors.New("Finish 的 ctx 已结束")
	}
	o.Response.Body = bytes.Clone(o.Response.Body)
	f.outcomes = append(f.outcomes, o)
	f.finished <- struct{}{}
	if f.finishErr != nil {
		return biz.IdempotencyRecordFailed, f.finishErr
	}
	return "", nil
}

func (f *fakeIdempotency) snapshot() ([]biz.IdempotencyRequest, []biz.IdempotencyOutcome) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]biz.IdempotencyRequest(nil), f.begins...), append([]biz.IdempotencyOutcome(nil), f.outcomes...)
}

// idemEnv 是挂了幂等中间件的测试网关（Echo 后端经 bufconn，出站挂 stats 探针）。
type idemEnv struct {
	handler http.Handler
	backend *idemBackend
	uc      *fakeIdempotency
	logs    *bytes.Buffer
	server  *grpc.Server
	conn    *grpc.ClientConn
}

func newIdemEnv(t *testing.T, timeout time.Duration) *idemEnv {
	t.Helper()
	fake := newFakeIdempotency()
	e := newIdemEnvWith(t, timeout, fake)
	e.uc = fake
	return e
}

// idemRoutes 是 echoRoutes 的幂等版本：Echo 的响应不含 SECRET 字段，可回放（与 routes.go 的计算结果一致）。
func idemRoutes(t *testing.T) *biz.RouteTable {
	t.Helper()
	tbl, err := biz.NewRouteTable([]biz.Route{
		{
			Method: http.MethodPost, Template: "/api/v1/testing/echo", RPC: "/iot.testing.v1.EchoService/Echo", Backend: "t",
			Replayable: true,
		},
		{
			Method: http.MethodGet, Template: "/api/v1/testing/public-echo/{message}", Backend: "t",
			RPC: "/iot.testing.v1.EchoService/PublicEcho", Anonymous: true, AnonymousClass: biz.AnonymousClassLogin,
		},
	})
	require.NoError(t, err)
	return tbl
}

// newIdemEnvWith 以给定的幂等用例创建测试网关（uc 字段为 nil）。
func newIdemEnvWith(t *testing.T, timeout time.Duration, uc IdempotencyUseCase) *idemEnv {
	t.Helper()
	e := &idemEnv{backend: &idemBackend{entered: make(chan context.Context, 1)}, logs: &bytes.Buffer{}}
	lis := bufconn.Listen(1 << 20)
	e.server = grpc.NewServer()
	testingv1.RegisterEchoServiceServer(e.server, e.backend)
	go func() { _ = e.server.Serve(lis) }()
	t.Cleanup(e.server.Stop)

	ew := httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"}
	RegisterMessages(ew.Catalog)
	logger := slog.New(slog.NewJSONHandler(e.logs, nil))
	mw, err := NewIdempotency(uc, ew, logger)
	require.NoError(t, err)
	users, err := biz.NewAuthenticator(fakeVerifier{}, passGuard{})
	require.NoError(t, err)
	mux, err := NewGatewayMux(GatewayConfig{
		BackendTimeouts: map[string]time.Duration{"t": timeout},
		Routes:          idemRoutes(t), Users: users, AccessKeys: fakeAccessKeys{}, Limiter: fakeLimiter{},
		After: []runtime.Middleware{mw.Middleware}, ErrorWriter: ew, Metrics: &fakeMetrics{}, Clock: clock.Real(),
	})
	require.NoError(t, err)
	cfg := grpcx.DefaultClientConfig("passthrough:///bufnet")
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, staticTokens("svc"),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(OutboundMetadata), grpc.WithStatsHandler(ProbeHandler{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	e.conn = conn
	require.NoError(t, testingv1.RegisterEchoServiceHandler(context.Background(), mux, conn))
	e.handler = httpx.Chain(mux, httpx.RequestID(), httpx.AccessLog(logger, slog.LevelInfo), httpx.ClientIP(nil),
		httpx.BodyLimit(1<<10), Deadline(timeout))
	return e
}

// connect 等待与后端的连接就绪，使短时限只用于请求本身，不含建连。
func (e *idemEnv) connect(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	e.conn.Connect()
	for s := e.conn.GetState(); s != connectivity.Ready; s = e.conn.GetState() {
		require.True(t, e.conn.WaitForStateChange(ctx, s), "等待后端连接就绪")
	}
}

// post 以已认证用户发送 POST /api/v1/testing/echo（带 Idempotency-Key k1）。
func (e *idemEnv) post(t *testing.T, body string, headers map[string]string) response {
	t.Helper()
	return do(t, e.handler, http.MethodPost, "/api/v1/testing/echo?b=2&a=1", body,
		merge(map[string]string{"Authorization": "Bearer good", "Idempotency-Key": "k1"}, headers))
}

func merge(ms ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// TestIdempotencyForward：占位后转发，后端收到完整请求体；Finish 拿到探针记录的结果与缓冲的响应；客户端收到原响应。
func TestIdempotencyForward(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t, 5*time.Second)
	res := e.post(t, `{"message":"hi"}`, nil)
	require.Equal(t, http.StatusOK, res.status, res.raw)
	assert.JSONEq(t, echoHi, res.raw)
	assert.Empty(t, res.header.Get(HeaderIdempotentReplayed))
	assert.Equal(t, []string{"hi"}, e.backend.calls())

	begins, outcomes := e.uc.snapshot()
	require.Len(t, begins, 1)
	b := begins[0]
	assert.Equal(t, &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1", SessionID: "s1"},
		b.Principal)
	assert.Equal(t, "/iot.testing.v1.EchoService/Echo", b.Route.RPC)
	assert.Equal(t, "k1", b.Key)
	assert.Equal(t, "/api/v1/testing/echo", b.Path)
	assert.Equal(t, "b=2&a=1", b.RawQuery)
	assert.Equal(t, "application/json", b.ContentType)
	assert.JSONEq(t, `{"message":"hi"}`, string(b.Body))
	assert.WithinDuration(t, time.Now().Add(5*time.Second), b.Deadline, time.Second)

	require.Len(t, outcomes, 1)
	o := outcomes[0]
	assert.True(t, o.Sent)
	assert.True(t, o.HeaderReceived)
	assert.True(t, o.FromBackend)
	assert.True(t, o.Ended)
	assert.Equal(t, errorx.CodeOK, o.Code)
	assert.Equal(t, http.StatusOK, o.Response.Status)
	assert.Equal(t, "application/json", o.Response.ContentType)
	assert.JSONEq(t, echoHi, string(o.Response.Body))
}

// TestIdempotencyOutcomes：探针区分后端给出的状态码（同为 409 的 ALREADY_EXISTS 与 ABORTED）、本地超时与请求未发出。
func TestIdempotencyOutcomes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		setup   func(e *idemEnv)
		timeout time.Duration
		status  int
		want    biz.IdempotencyOutcome
		action  biz.IdempotencyAction
		// anyOrigin 表示不比较 FromBackend：网关的截止时间经 grpc-timeout 传给后端，两端几乎同时到期，后端返回的
		// DEADLINE_EXCEEDED 可能先于本地超时到达；两种来源的处置相同
		anyOrigin bool
	}{
		{
			name: "后端 ALREADY_EXISTS", setup: func(e *idemEnv) { e.backend.err = status.Error(codes.AlreadyExists, "x") },
			status: http.StatusConflict, action: biz.ActionComplete,
			want: biz.IdempotencyOutcome{Sent: true, FromBackend: true, Ended: true, Code: errorx.CodeAlreadyExists},
		},
		{
			name: "后端 ABORTED", setup: func(e *idemEnv) { e.backend.err = status.Error(codes.Aborted, "x") },
			status: http.StatusConflict, action: biz.ActionRelease,
			want: biz.IdempotencyOutcome{Sent: true, FromBackend: true, Ended: true, Code: errorx.CodeAborted},
		},
		{
			name: "后端 INTERNAL", setup: func(e *idemEnv) { e.backend.err = status.Error(codes.Internal, "x") },
			status: http.StatusInternalServerError, action: biz.ActionMarkUnknown,
			want: biz.IdempotencyOutcome{Sent: true, FromBackend: true, Ended: true, Code: errorx.CodeInternal},
		},
		{
			name: "截止时间到", setup: func(e *idemEnv) { e.backend.gate = make(chan struct{}) },
			timeout: 300 * time.Millisecond, status: http.StatusGatewayTimeout, action: biz.ActionMarkUnknown,
			want:      biz.IdempotencyOutcome{Sent: true, Ended: true, Code: errorx.CodeDeadlineExceeded},
			anyOrigin: true,
		},
		{
			name: "请求未发出（后端不可达）", setup: func(e *idemEnv) { e.server.Stop() },
			status: http.StatusServiceUnavailable, action: biz.ActionRelease,
			want: biz.IdempotencyOutcome{Ended: true, Code: errorx.CodeUnavailable},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			timeout := c.timeout
			if timeout == 0 {
				timeout = 5 * time.Second
			}
			e := newIdemEnv(t, timeout)
			if c.timeout > 0 {
				e.connect(t)
			}
			c.setup(e)
			res := e.post(t, `{"message":"hi"}`, nil)
			assert.Equal(t, c.status, res.status, res.raw)
			_, outcomes := e.uc.snapshot()
			require.Len(t, outcomes, 1)
			got := outcomes[0]
			assert.Equal(t, c.status, got.Response.Status)
			got.Response = biz.StoredResponse{}
			if c.anyOrigin {
				got.FromBackend = c.want.FromBackend
			}
			assert.Equal(t, c.want, got)
			assert.Equal(t, c.action, biz.ClassifyOutcome(outcomes[0]))
		})
	}
}

// TestIdempotencyClientDisconnect：已占位的请求不随客户端断开取消，后端照常完成，结果照常写入。
func TestIdempotencyClientDisconnect(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t, 5*time.Second)
	e.backend.gate = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/testing/echo", strings.NewReader(`{"message":"x"}`))
	r.Header.Set("Authorization", "Bearer good")
	r.Header.Set("Idempotency-Key", "k1")
	r.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.handler.ServeHTTP(httptest.NewRecorder(), r)
	}()
	bctx := <-e.backend.entered
	cancel()
	// cancel() 同步取消 r.Context()；转发若未与客户端解耦，RST_STREAM 会在几毫秒内到达后端
	require.Never(t, func() bool { return bctx.Err() != nil }, 200*time.Millisecond, 10*time.Millisecond,
		"客户端断开不取消后端调用")
	close(e.backend.gate)
	<-done
	_, outcomes := e.uc.snapshot()
	require.Len(t, outcomes, 1)
	assert.Equal(t, http.StatusOK, outcomes[0].Response.Status)
	assert.Equal(t, errorx.CodeOK, outcomes[0].Code)
}

// TestIdempotencyBeginResults：回放、冲突、预算耗尽与存储不可用都不转发。
func TestIdempotencyBeginResults(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		replay     *biz.StoredResponse
		err        error
		result     string // Begin 返回的 result（访问日志的 idempotency 字段，空表示不写）
		status     int
		retryAfter string
	}{
		{
			name: "处理中：409 + Retry-After 1", err: biz.ErrIdempotencyInProgress, result: biz.IdempotencyInProgress,
			status: http.StatusConflict, retryAfter: "1",
		},
		{
			name: "结果未知：409", err: biz.ErrIdempotencyOutcomeUnknown, result: biz.IdempotencyOutcomeUnknown,
			status: http.StatusConflict,
		},
		{
			name: "不可回放：409", err: biz.ErrIdempotencyNotReplayable, result: biz.IdempotencyNotReplayable,
			status: http.StatusConflict,
		},
		{
			name: "摘要不同：400", err: biz.ErrIdempotencyKeyReused, result: biz.IdempotencyMismatch,
			status: http.StatusBadRequest,
		},
		{
			name: "预算耗尽：429", err: biz.ErrIdempotencyQuotaExhausted.WithMetadata(biz.MetadataRetryAfterMs, "2500"),
			result: biz.IdempotencyOverQuota, status: http.StatusTooManyRequests, retryAfter: "3",
		},
		{
			name: "存储不可用：503", err: biz.ErrStateUnavailable, result: biz.IdempotencyUnavailable,
			status: http.StatusServiceUnavailable, retryAfter: "1",
		},
		{name: "键非法：400，不写 idempotency", err: biz.ErrIdempotencyKeyInvalid, status: http.StatusBadRequest},
		{name: "回放", replay: &biz.StoredResponse{
			Status: http.StatusCreated, ContentType: "application/x-test", Body: []byte(`{"first":true}`),
		}, result: biz.IdempotencyReplayed, status: http.StatusCreated},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newIdemEnv(t, 5*time.Second)
			e.uc.beginErr, e.uc.replay, e.uc.beginResult = c.err, c.replay, c.result
			res := e.post(t, `{"message":"hi"}`, map[string]string{"X-Request-Id": "req-idem"})
			assert.Equal(t, c.status, res.status, res.raw)
			assert.Equal(t, c.retryAfter, res.header.Get("Retry-After"))
			assert.Empty(t, e.backend.calls(), "不转发")
			_, outcomes := e.uc.snapshot()
			assert.Empty(t, outcomes)
			assert.Equal(t, c.result, idempotencyLog(t, e.logs))
			if c.replay == nil {
				assert.Equal(t, errorx.ReasonOf(c.err), res.body.Reason)
				assert.Empty(t, res.header.Get(HeaderIdempotentReplayed))
				return
			}
			assert.Equal(t, `{"first":true}`, res.raw, "回放首次请求的原始字节")
			assert.Equal(t, "application/x-test", res.header.Get("Content-Type"))
			assert.Equal(t, "true", res.header.Get(HeaderIdempotentReplayed))
		})
	}
}

// idempotencyLog 返回访问日志（唯一一行带 status 的记录）中的 idempotency 字段，并断言该字段至多出现一次。
func idempotencyLog(t *testing.T, logs *bytes.Buffer) string {
	t.Helper()
	var found string
	for line := range strings.Lines(logs.String()) {
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec), line)
		if _, ok := rec["status"]; !ok {
			continue
		}
		require.LessOrEqual(t, strings.Count(line, `"idempotency":`), 1, "idempotency 字段只写一次：%s", line)
		found, _ = rec["idempotency"].(string)
	}
	return found
}

// TestIdempotencySkips：匿名路由、不带 Idempotency-Key 与 GET 请求直接放行，不调用幂等用例。
func TestIdempotencySkips(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t, 5*time.Second)
	res := do(t, e.handler, http.MethodPost, "/api/v1/testing/echo", `{"message":"a"}`,
		map[string]string{"Authorization": "Bearer good"})
	require.Equal(t, http.StatusOK, res.status, res.raw)
	res = do(t, e.handler, http.MethodGet, "/api/v1/testing/public-echo/x", "",
		map[string]string{"Idempotency-Key": "k1"})
	require.Equal(t, http.StatusOK, res.status, res.raw)
	begins, _ := e.uc.snapshot()
	assert.Empty(t, begins)

	// 认证中间件之外直接调用：已认证的 GET 与没有认证结果的请求都放行
	mw, err := NewIdempotency(e.uc, httpx.ErrorWriter{}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	var nexts int
	h := mw.Middleware(func(http.ResponseWriter, *http.Request, map[string]string) { nexts++ })
	user := WithAuthResult(context.Background(), AuthResult{Auth: biz.AuthJWT, Principal: &principal.Principal{ID: "u"}})
	for _, r := range []*http.Request{
		httptest.NewRequestWithContext(user, http.MethodGet, "/x", http.NoBody),
		httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/x", http.NoBody),
	} {
		r.Header.Set("Idempotency-Key", "k1")
		h(httptest.NewRecorder(), r, nil)
	}
	assert.Equal(t, 2, nexts)
	begins, _ = e.uc.snapshot()
	assert.Empty(t, begins)
}

// TestIdempotencyRequestErrors：多个 Idempotency-Key 按格式非法交给用例判定；请求体超限返回 413，不调用用例。
func TestIdempotencyRequestErrors(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t, 5*time.Second)
	e.uc.beginErr = biz.ErrIdempotencyKeyInvalid
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/testing/echo",
		strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer good")
	r.Header.Add("Idempotency-Key", "k1")
	r.Header.Add("Idempotency-Key", "k2")
	w := httptest.NewRecorder()
	e.handler.ServeHTTP(w, r)
	assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	begins, _ := e.uc.snapshot()
	require.Len(t, begins, 1)
	assert.Empty(t, begins[0].Key)

	res := e.post(t, `{"message":"`+strings.Repeat("x", 2<<10)+`"}`, nil)
	assert.Equal(t, http.StatusRequestEntityTooLarge, res.status, res.raw)
	assert.Equal(t, errorx.ReasonRequestBodyTooLarge, res.body.Reason)
	begins, _ = e.uc.snapshot()
	assert.Len(t, begins, 1)
	assert.Empty(t, e.backend.calls())
}

// TestIdempotencyFinishError：记录写入失败时写 ERROR 日志，响应照常写回。
func TestIdempotencyFinishError(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t, 5*time.Second)
	e.uc.finishErr = errors.New("valkey down")
	res := e.post(t, `{"message":"hi"}`, nil)
	require.Equal(t, http.StatusOK, res.status, res.raw)
	assert.Contains(t, e.logs.String(), "幂等记录写入失败")
	assert.Contains(t, e.logs.String(), `"level":"ERROR"`)
	assert.Contains(t, e.logs.String(), "/iot.testing.v1.EchoService/Echo")
}

// memIdemStore 是内存中的幂等记录（按 Lua 脚本的语义校验 owner）；failWrites 时 complete / mark_unknown / release 失败。
type memIdemStore struct {
	mu         sync.Mutex
	records    map[biz.IdempotencyKey]*memIdemRecord
	failWrites bool
}

type memIdemRecord struct {
	rec   biz.IdempotencyRecord
	owner string
}

var errMemStore = errors.New("valkey down")

func newMemIdemStore() *memIdemStore {
	return &memIdemStore{records: map[biz.IdempotencyKey]*memIdemRecord{}}
}

func (s *memIdemStore) Acquire(_ context.Context, key biz.IdempotencyKey, owner, digest string, _ time.Duration,
) (biz.IdempotencyRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.records[key]; ok {
		return r.rec, false, nil
	}
	s.records[key] = &memIdemRecord{rec: biz.IdempotencyRecord{State: biz.IdempotencyPending, Digest: digest}, owner: owner}
	return biz.IdempotencyRecord{}, true, nil
}

// write 在 owner 一致时修改记录。
func (s *memIdemStore) write(key biz.IdempotencyKey, owner string, f func(r *memIdemRecord)) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failWrites {
		return false, errMemStore
	}
	r, ok := s.records[key]
	if !ok || r.owner != owner {
		return false, nil
	}
	f(r)
	return true, nil
}

func (s *memIdemStore) Complete(_ context.Context, key biz.IdempotencyKey, owner string, resp *biz.StoredResponse,
	_ time.Duration,
) (bool, error) {
	return s.write(key, owner, func(r *memIdemRecord) {
		r.rec.State, r.rec.Replayable = biz.IdempotencyDone, resp != nil
		if resp != nil {
			r.rec.Response = *resp
		}
	})
}

func (s *memIdemStore) MarkUnknown(_ context.Context, key biz.IdempotencyKey, owner string, _ time.Duration,
) (bool, error) {
	return s.write(key, owner, func(r *memIdemRecord) { r.rec.State = biz.IdempotencyUnsure })
}

func (s *memIdemStore) Release(_ context.Context, key biz.IdempotencyKey, owner string) (bool, error) {
	return s.write(key, owner, func(*memIdemRecord) { delete(s.records, key) })
}

// memIdemBudget 是合并两级的内存预算（剩余 KiB）。
type memIdemBudget struct {
	mu        sync.Mutex
	remaining int
}

func (b *memIdemBudget) Check(context.Context, string) (time.Duration, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return time.Second, b.remaining >= 1, nil
}

func (b *memIdemBudget) Charge(_ context.Context, _ string, kib int) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if kib > b.remaining {
		return false, nil
	}
	b.remaining -= kib
	return true, nil
}

type nopIdemMetrics struct{}

func (nopIdemMetrics) IdempotencyRequest(string) {}

// newRealIdemEnv 创建使用真实 biz.Idempotency（内存记录与预算，max_response_bytes 8 KiB）的测试网关。
func newRealIdemEnv(t *testing.T, timeout time.Duration, store *memIdemStore, budget *memIdemBudget) *idemEnv {
	t.Helper()
	uc, err := biz.NewIdempotency(store, budget, nopIdemMetrics{}, clock.Real(),
		biz.IdempotencyConfig{TTL: time.Hour, MaxResponseBytes: 8 << 10})
	require.NoError(t, err)
	return newIdemEnvWith(t, timeout, uc)
}

// TestIdempotencyResponseTooLargeForClient：后端已执行并返回了超过 apigw 客户端接收上限（4 MiB）的响应，本地
// RESOURCE_EXHAUSTED 映射为 429。后端已发出响应头，结果记为未知：同一键重试得到 409 outcome_unknown，后端只执行一次。
func TestIdempotencyResponseTooLargeForClient(t *testing.T) {
	t.Parallel()
	e := newRealIdemEnv(t, 5*time.Second, newMemIdemStore(), &memIdemBudget{remaining: 1 << 20})
	e.backend.size = 5 << 20
	first := e.post(t, `{"message":"hi"}`, nil)
	require.Equal(t, http.StatusTooManyRequests, first.status, first.raw)
	again := e.post(t, `{"message":"hi"}`, nil)
	assert.Equal(t, http.StatusConflict, again.status, again.raw)
	assert.Equal(t, errorx.ReasonConflict, again.body.Reason)
	assert.Contains(t, again.raw, biz.IdempotencyStateOutcomeUnknown)
	assert.Len(t, e.backend.calls(), 1, "后端只执行一次")
}

// TestIdempotencyAccessLog：访问日志的 idempotency 字段取 idempotency_requests 的 result，转发的请求取 Finish 最后计入的
// 结果，可回放的正常完成为 acquired。
func TestIdempotencyAccessLog(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		budget  int
		fail    bool
		size    int
		gate    bool
		timeout time.Duration
		status  int
		result  string
	}{
		{name: "正常完成", budget: 100, status: http.StatusOK, result: biz.IdempotencyAcquired},
		{name: "预算耗尽", budget: 0, status: http.StatusTooManyRequests, result: biz.IdempotencyOverQuota},
		{
			name: "字节预算不足（对外 200）", budget: 1, size: 2 << 10, status: http.StatusOK,
			result: biz.IdempotencyBytesOverQuota,
		},
		{name: "记录写入失败", budget: 100, fail: true, status: http.StatusOK, result: biz.IdempotencyRecordFailed},
		{
			name: "后端超时", budget: 100, gate: true, timeout: 300 * time.Millisecond, status: http.StatusGatewayTimeout,
			result: biz.IdempotencyUnknown,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			timeout := c.timeout
			if timeout == 0 {
				timeout = 5 * time.Second
			}
			store := newMemIdemStore()
			store.failWrites = c.fail
			e := newRealIdemEnv(t, timeout, store, &memIdemBudget{remaining: c.budget})
			e.backend.size = c.size
			if c.gate {
				e.backend.gate = make(chan struct{})
			}
			res := e.post(t, `{"message":"hi"}`, nil)
			require.Equal(t, c.status, res.status, res.raw)
			assert.Equal(t, c.result, idempotencyLog(t, e.logs))
		})
	}
}

func TestNewIdempotencyValidation(t *testing.T) {
	t.Parallel()
	_, err := NewIdempotency(nil, httpx.ErrorWriter{}, slog.New(slog.DiscardHandler))
	require.Error(t, err)
	_, err = NewIdempotency(newFakeIdempotency(), httpx.ErrorWriter{}, nil)
	require.Error(t, err)
}

// TestProbeStatus：探针在 *stats.InHeader 上记录响应头已到达，在 *stats.End 上记录最终状态码；调用结束之前没有状态码。
func TestProbeStatus(t *testing.T) {
	t.Parallel()
	h := ProbeHandler{}
	ctx, p := WithProbe(context.Background())
	_, ok := p.Status()
	assert.False(t, ok)
	assert.False(t, p.ResponseHeaderReceived())
	h.HandleRPC(ctx, &stats.InHeader{Client: true})
	assert.True(t, p.ResponseHeaderReceived(), "响应头记录在 *stats.InHeader 上")
	h.HandleRPC(ctx, &stats.End{Client: true, Error: status.Error(codes.AlreadyExists, "x")})
	code, ok := p.Status()
	assert.True(t, ok)
	assert.Equal(t, codes.AlreadyExists, code)
	h.HandleRPC(ctx, &stats.End{Client: true})
	code, _ = p.Status()
	assert.Equal(t, codes.OK, code)
}

// TestDetach：转发用的 context 不随客户端断开取消，保留原截止时间（没有截止时间时也不随之取消）。
func TestDetach(t *testing.T) {
	t.Parallel()
	parent, cancel := context.WithCancel(context.Background())
	ctx, stop := detach(parent)
	defer stop()
	cancel()
	require.NoError(t, ctx.Err())
	_, ok := ctx.Deadline()
	assert.False(t, ok)

	dl := time.Now().Add(time.Hour)
	parent, cancel = context.WithDeadline(context.Background(), dl)
	ctx2, stop2 := detach(parent)
	defer stop2()
	cancel()
	require.NoError(t, ctx2.Err())
	got, ok := ctx2.Deadline()
	assert.True(t, ok)
	assert.Equal(t, dl, got)
}
