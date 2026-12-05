package biz_test

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 测试替身（TEST-22）：与 Lua 脚本语义一致的内存幂等记录、可配置的预算与结果计数。

var errValkey = errors.New("valkey down")

// memRecord 是内存中的一条幂等记录。
type memRecord struct {
	biz.IdempotencyRecord
	owner string
	ttl   time.Duration
}

// memStore 按 Lua 脚本的语义实现 biz.IdempotencyStore；err 中的模式返回错误。
type memStore struct {
	records map[biz.IdempotencyKey]*memRecord
	err     map[string]error // acquire / complete / unknown / release
	leases  []time.Duration
}

func newMemStore() *memStore {
	return &memStore{records: map[biz.IdempotencyKey]*memRecord{}, err: map[string]error{}}
}

func (s *memStore) Acquire(_ context.Context, key biz.IdempotencyKey, owner, digest string, lease time.Duration,
) (biz.IdempotencyRecord, bool, error) {
	if err := s.err["acquire"]; err != nil {
		return biz.IdempotencyRecord{}, false, err
	}
	if r, ok := s.records[key]; ok {
		return r.IdempotencyRecord, false, nil
	}
	s.leases = append(s.leases, lease)
	s.records[key] = &memRecord{
		IdempotencyRecord: biz.IdempotencyRecord{State: biz.IdempotencyPending, Digest: digest}, owner: owner,
		ttl: lease,
	}
	return biz.IdempotencyRecord{}, true, nil
}

func (s *memStore) owned(key biz.IdempotencyKey, owner string) (*memRecord, bool) {
	r, ok := s.records[key]
	return r, ok && r.owner == owner
}

func (s *memStore) Complete(_ context.Context, key biz.IdempotencyKey, owner string, resp *biz.StoredResponse,
	ttl time.Duration,
) (bool, error) {
	if err := s.err["complete"]; err != nil {
		return false, err
	}
	r, ok := s.owned(key, owner)
	if !ok {
		return false, nil
	}
	r.State, r.ttl, r.Replayable = biz.IdempotencyDone, ttl, resp != nil
	if resp != nil {
		r.Response = *resp
	}
	return true, nil
}

func (s *memStore) MarkUnknown(_ context.Context, key biz.IdempotencyKey, owner string, ttl time.Duration,
) (bool, error) {
	if err := s.err["unknown"]; err != nil {
		return false, err
	}
	r, ok := s.owned(key, owner)
	if !ok {
		return false, nil
	}
	r.State, r.ttl = biz.IdempotencyUnsure, ttl
	return true, nil
}

func (s *memStore) Release(_ context.Context, key biz.IdempotencyKey, owner string) (bool, error) {
	if err := s.err["release"]; err != nil {
		return false, err
	}
	if _, ok := s.owned(key, owner); !ok {
		return false, nil
	}
	delete(s.records, key)
	return true, nil
}

// expire 模拟租期到期后被其他请求重新占位：owner 改变。
func (s *memStore) steal() {
	for _, r := range s.records {
		r.owner = "other"
	}
}

// memBudget 是可配置的两级预算：remaining 为剩余 KiB（两级合并为一个数），charges 记录每次扣减。
type memBudget struct {
	remaining  int
	retryAfter time.Duration
	checkErr   error
	chargeErr  error
	charges    []int
	tenants    []string
}

func (b *memBudget) Check(_ context.Context, tenant string) (time.Duration, bool, error) {
	b.tenants = append(b.tenants, tenant)
	if b.checkErr != nil {
		return 0, false, b.checkErr
	}
	if b.remaining < 1 {
		return b.retryAfter, false, nil
	}
	return 0, true, nil
}

func (b *memBudget) Charge(_ context.Context, _ string, kib int) (bool, error) {
	b.charges = append(b.charges, kib)
	if b.chargeErr != nil {
		return false, b.chargeErr
	}
	if kib > b.remaining {
		return false, nil
	}
	b.remaining -= kib
	return true, nil
}

// idemMetrics 记录幂等结果。
type idemMetrics struct{ results []string }

func (m *idemMetrics) IdempotencyRequest(result string) { m.results = append(m.results, result) }

type idemEnv struct {
	uc      *biz.Idempotency
	store   *memStore
	budget  *memBudget
	metrics *idemMetrics
	clock   *clock.Fake
}

func newIdemEnv(t *testing.T) *idemEnv {
	t.Helper()
	e := &idemEnv{
		store: newMemStore(), budget: &memBudget{remaining: 1 << 20}, metrics: &idemMetrics{},
		clock: clock.NewFake(time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)),
	}
	var err error
	e.uc, err = biz.NewIdempotency(e.store, e.budget, e.metrics, e.clock,
		biz.IdempotencyConfig{TTL: 24 * time.Hour, MaxResponseBytes: 64})
	require.NoError(t, err)
	return e
}

var (
	idemUser  = &principal.Principal{Type: principal.TypeUser, ID: userA, TenantID: tenantA}
	idemRoute = biz.Route{
		Method: "POST", Template: "/api/v1/apps", RPC: "/iot.iam.v1.AppService/CreateApp", Backend: "iam",
		Replayable: true,
	}
)

// request 返回一个可占位的请求（截止时间为当前时刻 + 5 秒）。
func (e *idemEnv) request(key, body string) biz.IdempotencyRequest {
	return biz.IdempotencyRequest{
		Principal: idemUser, Route: idemRoute, Key: key, Path: "/api/v1/apps", RawQuery: "b=2&a=1",
		ContentType: "application/json", Body: []byte(body), Deadline: e.clock.Now().Add(5 * time.Second),
	}
}

// begin 占位并断言成功。
func (e *idemEnv) begin(t *testing.T, req biz.IdempotencyRequest) *biz.IdempotencyTicket {
	t.Helper()
	tk, replay, result, err := e.uc.Begin(context.Background(), req)
	require.NoError(t, err)
	require.Nil(t, replay)
	require.NotNil(t, tk)
	require.Equal(t, biz.IdempotencyAcquired, result)
	return tk
}

// finish 写入结果并断言成功，返回 Finish 的 result。
func (e *idemEnv) finish(t *testing.T, tk *biz.IdempotencyTicket, o biz.IdempotencyOutcome) string {
	t.Helper()
	result, err := e.uc.Finish(context.Background(), tk, o)
	require.NoError(t, err)
	return result
}

func ok200(body string) biz.IdempotencyOutcome {
	return biz.IdempotencyOutcome{
		Sent: true, FromBackend: true, Ended: true, Code: errorx.CodeOK,
		Response: biz.StoredResponse{Status: 200, ContentType: "application/json", Body: []byte(body)},
	}
}

func TestValidIdempotencyKey(t *testing.T) {
	t.Parallel()
	for key, want := range map[string]bool{
		"":                          false,
		"a":                         true,
		"Az09._:-":                  true,
		strings.Repeat("k", 128):    true,
		strings.Repeat("k", 129):    false,
		"has space":                 false,
		"中文":                        false,
		"a/b":                       false,
		"0190a6b2-6c1e-7cc0-8000-1": true,
	} {
		assert.Equal(t, want, biz.ValidIdempotencyKey(key), key)
	}
}

// keyPattern 是幂等键格式的参照实现（设计第 5.5 节）。
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func FuzzIdempotencyKey(f *testing.F) {
	for _, s := range []string{"", "a", "Az09._:-", strings.Repeat("k", 128), strings.Repeat("k", 129), "a\x00", "é"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, key string) {
		assert.Equal(t, keyPattern.MatchString(key), biz.ValidIdempotencyKey(key), "%q", key)
	})
}

func TestRequestDigest(t *testing.T) {
	t.Parallel()
	base := biz.RequestDigest("POST", "/api/v1/apps", "/api/v1/apps", "b=2&a=1&a=0", "application/json", []byte("{}"))
	assert.Len(t, base, 64)
	assert.Equal(t, base,
		biz.RequestDigest("POST", "/api/v1/apps", "/api/v1/apps", "a=1&a=0&b=2", "application/json", []byte("{}")),
		"查询串按参数名排序")
	for name, d := range map[string]string{
		"同名参数顺序不同": biz.RequestDigest("POST", "/api/v1/apps", "/api/v1/apps", "a=0&a=1&b=2", "application/json",
			[]byte("{}")),
		"方法不同": biz.RequestDigest("PUT", "/api/v1/apps", "/api/v1/apps", "b=2&a=1&a=0", "application/json", []byte("{}")),
		"路径不同": biz.RequestDigest("POST", "/api/v1/apps", "/api/v1/apps2", "b=2&a=1&a=0", "application/json", []byte("{}")),
		"Content-Type 不同": biz.RequestDigest("POST", "/api/v1/apps", "/api/v1/apps", "b=2&a=1&a=0", "text/plain",
			[]byte("{}")),
		"请求体不同": biz.RequestDigest("POST", "/api/v1/apps", "/api/v1/apps", "b=2&a=1&a=0", "application/json",
			[]byte("{ }")),
		"段边界移动（长度前缀）": biz.RequestDigest("POS", "T/api/v1/apps", "/api/v1/apps", "b=2&a=1&a=0", "application/json",
			[]byte("{}")),
	} {
		assert.NotEqual(t, base, d, name)
	}
	assert.Equal(t, biz.RequestDigest("POST", "/t", "/t", "", "", nil), biz.RequestDigest("POST", "/t", "/t", "", "", []byte{}))
}

func TestClassifyOutcome(t *testing.T) {
	t.Parallel()
	o := func(sent, backend, ended bool, code errorx.Code, status int) biz.IdempotencyOutcome {
		return biz.IdempotencyOutcome{
			Sent: sent, FromBackend: backend, Ended: ended, Code: code, Response: biz.StoredResponse{Status: status},
		}
	}
	// withHeader 标记后端已发出响应头（*stats.InHeader）
	withHeader := func(o biz.IdempotencyOutcome) biz.IdempotencyOutcome { o.HeaderReceived = true; return o }
	cases := []struct {
		name string
		o    biz.IdempotencyOutcome
		want biz.IdempotencyAction
	}{
		{"请求未写出（JSON 解析失败等）", o(false, false, false, errorx.CodeOK, 400), biz.ActionRelease},
		{"请求未写出的 UNAVAILABLE", o(false, false, true, errorx.CodeUnavailable, 503), biz.ActionRelease},
		{"未写出的 429", o(false, false, true, errorx.CodeResourceExhausted, 429), biz.ActionRelease},
		{"2xx", o(true, true, true, errorx.CodeOK, 200), biz.ActionComplete},
		{"2xx（收到响应头）", withHeader(o(true, true, true, errorx.CodeOK, 200)), biz.ActionComplete},
		{"后端 ALREADY_EXISTS（409）", o(true, true, true, errorx.CodeAlreadyExists, 409), biz.ActionComplete},
		{"后端 INVALID_ARGUMENT", o(true, true, true, errorx.CodeInvalidArgument, 400), biz.ActionComplete},
		{"后端 NOT_FOUND", o(true, true, true, errorx.CodeNotFound, 404), biz.ActionComplete},
		{"后端 PERMISSION_DENIED", o(true, true, true, errorx.CodePermissionDenied, 403), biz.ActionComplete},
		{"后端 FAILED_PRECONDITION", o(true, true, true, errorx.CodeFailedPrecondition, 400), biz.ActionComplete},
		{"后端 UNAUTHENTICATED（401）", o(true, true, true, errorx.CodeUnauthenticated, 401), biz.ActionRelease},
		{"后端 RESOURCE_EXHAUSTED（429）", o(true, true, true, errorx.CodeResourceExhausted, 429), biz.ActionRelease},
		{"调用成功但写给客户端 408", o(true, true, true, errorx.CodeOK, 408), biz.ActionMarkUnknown},
		{"后端 UNAVAILABLE", o(true, true, true, errorx.CodeUnavailable, 503), biz.ActionRelease},
		{"后端 ABORTED（409）", o(true, true, true, errorx.CodeAborted, 409), biz.ActionRelease},
		{"后端 UNIMPLEMENTED", o(true, true, true, errorx.CodeUnimplemented, 501), biz.ActionRelease},
		{"传输中断的 UNAVAILABLE", o(true, false, true, errorx.CodeUnavailable, 503), biz.ActionMarkUnknown},
		{
			"本地 RESOURCE_EXHAUSTED（已写出、无 trailer、429）", o(true, false, true, errorx.CodeResourceExhausted, 429),
			biz.ActionMarkUnknown,
		},
		{
			"本地 UNAUTHENTICATED（已写出、无 trailer、401）", o(true, false, true, errorx.CodeUnauthenticated, 401),
			biz.ActionMarkUnknown,
		},
		{
			"收到 trailer 但响应头已到达（超过接收上限）",
			withHeader(o(true, true, true, errorx.CodeResourceExhausted, 429)), biz.ActionMarkUnknown,
		},
		{
			"收到响应头后传输中断", withHeader(o(true, false, true, errorx.CodeUnavailable, 503)),
			biz.ActionMarkUnknown,
		},
		{"截止时间到", o(true, false, true, errorx.CodeDeadlineExceeded, 504), biz.ActionMarkUnknown},
		{"后端返回 DEADLINE_EXCEEDED", o(true, true, true, errorx.CodeDeadlineExceeded, 504), biz.ActionMarkUnknown},
		{"取消", o(true, false, true, errorx.CodeCanceled, 499), biz.ActionMarkUnknown},
		{"后端 INTERNAL", o(true, true, true, errorx.CodeInternal, 500), biz.ActionMarkUnknown},
		{"后端 UNKNOWN", o(true, true, true, errorx.CodeUnknown, 500), biz.ActionMarkUnknown},
		{"后端 DATA_LOSS", o(true, true, true, errorx.CodeDataLoss, 500), biz.ActionMarkUnknown},
		{"没有 trailer 的 4xx 类", o(true, false, true, errorx.CodeInvalidArgument, 400), biz.ActionMarkUnknown},
		{"调用成功但响应写出失败", o(true, true, true, errorx.CodeOK, 500), biz.ActionMarkUnknown},
		{"已写出但调用未结束", o(true, false, false, errorx.CodeOK, 500), biz.ActionMarkUnknown},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, biz.ClassifyOutcome(c.o), c.name)
	}
}

func TestIdempotencyBeginAcquire(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t)
	req := e.request("k1", "{}")
	e.begin(t, req)
	assert.Equal(t, []time.Duration{10 * time.Second}, e.store.leases, "租期 = 截止时间剩余 + 5 秒")
	assert.Equal(t, []string{tenantA32}, e.budget.tenants, "预算按（目标）租户的紧凑形式")
	assert.Equal(t, []string{biz.IdempotencyAcquired}, e.metrics.results)
	require.Len(t, e.store.records, 1)
	for k, r := range e.store.records {
		assert.Equal(t, tenantA32, k.Tenant)
		assert.Len(t, k.Hash, 32)
		assert.Equal(t, biz.IdempotencyPending, r.State)
		assert.Len(t, r.owner, 26)
	}

	// 同一主体、同一键，在另一路由、另一主体或代租户下都是不同的记录
	other := req
	other.Route.Template = "/api/v1/roles"
	e.begin(t, other)
	other = req
	other.Principal = &principal.Principal{Type: principal.TypeApp, ID: userA, TenantID: tenantA}
	e.begin(t, other)
	other = req
	other.Principal = &principal.Principal{Type: principal.TypeUser, ID: userA, TenantID: tenantB, HomeTenantID: tenantA}
	e.begin(t, other)
	assert.Len(t, e.store.records, 4)
	assert.Equal(t, tenantB32, e.budget.tenants[3], "代租户的预算按目标租户")
}

func TestIdempotencyBeginExisting(t *testing.T) {
	t.Parallel()
	replayed := biz.StoredResponse{Status: 201, ContentType: "application/json", Body: []byte(`{"name":"apps/1"}`)}
	cases := []struct {
		name   string
		setup  func(t *testing.T, e *idemEnv, tk *biz.IdempotencyTicket)
		body   string
		err    error
		state  string
		result string
		replay *biz.StoredResponse
	}{
		{
			name: "处理中", setup: func(*testing.T, *idemEnv, *biz.IdempotencyTicket) {}, body: "{}",
			err: biz.ErrIdempotencyInProgress, state: biz.IdempotencyStateInProgress, result: biz.IdempotencyInProgress,
		},
		{
			name: "处理中但摘要不同", setup: func(*testing.T, *idemEnv, *biz.IdempotencyTicket) {}, body: `{"x":1}`,
			err: biz.ErrIdempotencyKeyReused, result: biz.IdempotencyMismatch,
		},
		{name: "已完成可回放", setup: func(t *testing.T, e *idemEnv, tk *biz.IdempotencyTicket) {
			e.finish(t, tk, biz.IdempotencyOutcome{Sent: true, FromBackend: true, Ended: true, Response: replayed})
		}, body: "{}", replay: &replayed, result: biz.IdempotencyReplayed},
		{name: "已完成但摘要不同", setup: func(t *testing.T, e *idemEnv, tk *biz.IdempotencyTicket) {
			e.finish(t, tk, ok200("{}"))
		}, body: `{"x":1}`, err: biz.ErrIdempotencyKeyReused, result: biz.IdempotencyMismatch},
		{
			name: "已完成不可回放", setup: func(t *testing.T, e *idemEnv, tk *biz.IdempotencyTicket) {
				e.finish(t, tk, ok200(strings.Repeat("x", 65)))
			}, body: "{}", err: biz.ErrIdempotencyNotReplayable, state: biz.IdempotencyStateCompletedNotReplayable,
			result: biz.IdempotencyNotReplayable,
		},
		{
			name: "结果未知", setup: func(t *testing.T, e *idemEnv, tk *biz.IdempotencyTicket) {
				e.finish(t, tk, biz.IdempotencyOutcome{
					Sent: true, Ended: true, Code: errorx.CodeDeadlineExceeded, Response: biz.StoredResponse{Status: 504},
				})
			}, body: "{}", err: biz.ErrIdempotencyOutcomeUnknown, state: biz.IdempotencyStateOutcomeUnknown,
			result: biz.IdempotencyOutcomeUnknown,
		},
		{name: "结果未知但摘要不同", setup: func(t *testing.T, e *idemEnv, tk *biz.IdempotencyTicket) {
			e.finish(t, tk, biz.IdempotencyOutcome{
				Sent: true, Ended: true, Code: errorx.CodeInternal, FromBackend: true,
				Response: biz.StoredResponse{Status: 500},
			})
		}, body: `{"x":1}`, err: biz.ErrIdempotencyKeyReused, result: biz.IdempotencyMismatch},
		{name: "状态非法", setup: func(_ *testing.T, e *idemEnv, _ *biz.IdempotencyTicket) {
			for _, r := range e.store.records {
				r.State = "z"
			}
		}, body: "{}", err: biz.ErrStateUnavailable, result: biz.IdempotencyUnavailable},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newIdemEnv(t)
			c.setup(t, e, e.begin(t, e.request("k1", "{}")))
			e.metrics.results = nil
			tk, replay, result, err := e.uc.Begin(context.Background(), e.request("k1", c.body))
			assert.Nil(t, tk)
			assert.Equal(t, c.replay, replay)
			if c.err != nil {
				require.ErrorIs(t, err, c.err)
				assert.Equal(t, c.state, errorx.From(err).Metadata()[biz.MetadataIdempotencyState])
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, []string{c.result}, e.metrics.results)
			assert.Equal(t, c.result, result, "返回的 result 与计入的指标一致")
		})
	}
}

func TestIdempotencyBeginRejects(t *testing.T) {
	t.Parallel()
	t.Run("键非法", func(t *testing.T) {
		t.Parallel()
		e := newIdemEnv(t)
		_, _, result, err := e.uc.Begin(context.Background(), e.request("bad key", "{}"))
		require.ErrorIs(t, err, biz.ErrIdempotencyKeyInvalid)
		assert.Empty(t, result, "键非法不计指标")
		assert.Empty(t, e.metrics.results)
		ex := errorx.From(err)
		assert.Equal(t, errorx.CodeInvalidArgument, ex.Code())
		assert.Equal(t, "Idempotency-Key", ex.Metadata()[biz.MetadataHeader])
		assert.Empty(t, e.budget.tenants, "键非法时不查询预算")
	})
	t.Run("预算耗尽：429，不占位", func(t *testing.T) {
		t.Parallel()
		e := newIdemEnv(t)
		e.budget.remaining, e.budget.retryAfter = 0, 1500*time.Microsecond
		_, _, result, err := e.uc.Begin(context.Background(), e.request("k1", "{}"))
		require.ErrorIs(t, err, biz.ErrIdempotencyQuotaExhausted)
		assert.Equal(t, biz.IdempotencyOverQuota, result)
		ex := errorx.From(err)
		assert.Equal(t, errorx.CodeResourceExhausted, ex.Code())
		assert.Equal(t, errorx.ReasonRateLimited, ex.Reason())
		assert.Equal(t, biz.IdempotencyStateQuotaExhausted, ex.Metadata()[biz.MetadataIdempotencyState])
		assert.Equal(t, "2", ex.Metadata()[biz.MetadataRetryAfterMs], "向上取整到毫秒")
		assert.Empty(t, e.store.records)
		assert.Equal(t, []string{biz.IdempotencyOverQuota}, e.metrics.results)
	})
	t.Run("预算查询失败：503，不占位", func(t *testing.T) {
		t.Parallel()
		e := newIdemEnv(t)
		e.budget.checkErr = errValkey
		_, _, result, err := e.uc.Begin(context.Background(), e.request("k1", "{}"))
		require.ErrorIs(t, err, errValkey)
		assert.Equal(t, biz.IdempotencyUnavailable, result)
		assert.Empty(t, e.store.records)
		assert.Equal(t, []string{biz.IdempotencyUnavailable}, e.metrics.results)
	})
	t.Run("占位失败：503", func(t *testing.T) {
		t.Parallel()
		e := newIdemEnv(t)
		e.store.err["acquire"] = errValkey
		_, _, result, err := e.uc.Begin(context.Background(), e.request("k1", "{}"))
		require.ErrorIs(t, err, errValkey)
		assert.Equal(t, biz.IdempotencyUnavailable, result)
		assert.Equal(t, []string{biz.IdempotencyUnavailable}, e.metrics.results)
	})
	t.Run("缺少主体或截止时间：INTERNAL", func(t *testing.T) {
		t.Parallel()
		e := newIdemEnv(t)
		req := e.request("k1", "{}")
		req.Principal = nil
		_, _, result, err := e.uc.Begin(context.Background(), req)
		assert.Equal(t, errorx.CodeInternal, errorx.From(err).Code())
		assert.Empty(t, result)
		req = e.request("k1", "{}")
		req.Deadline = time.Time{}
		_, _, result, err = e.uc.Begin(context.Background(), req)
		assert.Equal(t, errorx.CodeInternal, errorx.From(err).Code())
		assert.Empty(t, result)
		assert.Empty(t, e.metrics.results, "缺主体或截止时间不计指标")
	})
}

func TestIdempotencyFinish(t *testing.T) {
	t.Parallel()
	unknownOutcome := biz.IdempotencyOutcome{
		Sent: true, Ended: true, Code: errorx.CodeDeadlineExceeded, Response: biz.StoredResponse{Status: 504},
	}
	releaseOutcome := biz.IdempotencyOutcome{Response: biz.StoredResponse{Status: 503}}
	cases := []struct {
		name       string
		replayable bool
		remaining  int
		outcome    biz.IdempotencyOutcome
		state      biz.IdempotencyState // 空表示记录已删除
		kept       bool
		charges    []int
		results    []string
	}{
		{
			name: "可回放：按记录大小扣费并保存响应", replayable: true, remaining: 100, outcome: ok200(strings.Repeat("x", 40)),
			state: biz.IdempotencyDone, kept: true, charges: []int{1},
		},
		{
			name: "路由不可回放（含 SECRET 字段）：只记已完成，扣 1 KiB", outcome: ok200("{}"), remaining: 100,
			state: biz.IdempotencyDone, charges: []int{1},
		},
		{
			name: "响应体超过上限：只记已完成", replayable: true, remaining: 100, outcome: ok200(strings.Repeat("x", 65)),
			state: biz.IdempotencyDone, charges: []int{1}, results: []string{biz.IdempotencyTooLarge},
		},
		{
			name: "字节预算不足：改记不可回放，扣 1 KiB", replayable: true, remaining: 0, outcome: ok200("{}"),
			state: biz.IdempotencyDone, charges: []int{1, 1}, results: []string{biz.IdempotencyBytesOverQuota},
		},
		{
			name: "结果未知：扣 1 KiB", replayable: true, remaining: 100, outcome: unknownOutcome,
			state: biz.IdempotencyUnsure, charges: []int{1}, results: []string{biz.IdempotencyUnknown},
		},
		{
			name: "结果未知且预算不足：仍写入，扣 1 KiB", replayable: true, remaining: 0, outcome: unknownOutcome,
			state: biz.IdempotencyUnsure, charges: []int{1}, results: []string{biz.IdempotencyUnknown},
		},
		{
			name: "确定未执行：释放", replayable: true, remaining: 100, outcome: releaseOutcome,
			results: []string{biz.IdempotencyReleased},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newIdemEnv(t)
			req := e.request("k1", "{}")
			req.Route.Replayable = c.replayable
			tk := e.begin(t, req)
			e.budget.remaining, e.metrics.results = c.remaining, nil
			result := e.finish(t, tk, c.outcome)
			assert.Equal(t, c.charges, e.budget.charges)
			assert.Equal(t, c.results, e.metrics.results)
			var last string // 返回最后计入的结果；可回放的正常完成不另计
			if len(c.results) > 0 {
				last = c.results[len(c.results)-1]
			}
			assert.Equal(t, last, result)
			if c.state == "" {
				assert.Empty(t, e.store.records)
				return
			}
			require.Len(t, e.store.records, 1)
			for _, r := range e.store.records {
				assert.Equal(t, c.state, r.State)
				assert.Equal(t, 24*time.Hour, r.ttl)
				assert.Equal(t, c.kept, r.Replayable)
				if c.kept {
					assert.Equal(t, c.outcome.Response, r.Response)
				}
			}
		})
	}
}

func TestIdempotencyRecordKiB(t *testing.T) {
	t.Parallel()
	for body, want := range map[int]int{0: 1, 1024 - 256 - 16: 1, 1024 - 256 - 15: 2, 4096: 5} {
		e := newIdemEnv(t)
		var err error
		e.uc, err = biz.NewIdempotency(e.store, e.budget, e.metrics, e.clock,
			biz.IdempotencyConfig{TTL: time.Hour, MaxResponseBytes: 8192})
		require.NoError(t, err)
		tk := e.begin(t, e.request("k1", "{}"))
		o := ok200(strings.Repeat("x", body)) // Content-Type application/json 为 16 字节
		e.finish(t, tk, o)
		assert.Equal(t, []int{want}, e.budget.charges, "响应体 %d 字节", body)
	}
}

func TestIdempotencyFinishRecordFailed(t *testing.T) {
	t.Parallel()
	unknownOutcome := biz.IdempotencyOutcome{
		Sent: true, Ended: true, Code: errorx.CodeInternal, FromBackend: true,
		Response: biz.StoredResponse{Status: 500},
	}
	cases := []struct {
		name    string
		mutate  func(e *idemEnv)
		outcome biz.IdempotencyOutcome
		results []string
	}{
		{
			"complete 扣费失败", func(e *idemEnv) { e.budget.chargeErr = errValkey }, ok200("{}"),
			[]string{biz.IdempotencyRecordFailed},
		},
		{
			"complete 写入失败", func(e *idemEnv) { e.store.err["complete"] = errValkey }, ok200("{}"),
			[]string{biz.IdempotencyRecordFailed},
		},
		{"complete 时占位已过期", (*idemEnv).stealAll, ok200("{}"), []string{biz.IdempotencyRecordFailed}},
		{"不可回放时扣费失败", func(e *idemEnv) {
			e.budget.chargeErr = errValkey
		}, ok200(strings.Repeat("x", 65)), []string{biz.IdempotencyTooLarge, biz.IdempotencyRecordFailed}},
		{
			"mark_unknown 扣费失败", func(e *idemEnv) { e.budget.chargeErr = errValkey }, unknownOutcome,
			[]string{biz.IdempotencyRecordFailed},
		},
		{
			"mark_unknown 写入失败", func(e *idemEnv) { e.store.err["unknown"] = errValkey }, unknownOutcome,
			[]string{biz.IdempotencyRecordFailed},
		},
		{"mark_unknown 时占位已过期", (*idemEnv).stealAll, unknownOutcome, []string{biz.IdempotencyRecordFailed}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newIdemEnv(t)
			tk := e.begin(t, e.request("k1", "{}"))
			e.metrics.results = nil
			c.mutate(e)
			result, err := e.uc.Finish(context.Background(), tk, c.outcome)
			require.Error(t, err)
			assert.Equal(t, c.results, e.metrics.results)
			assert.Equal(t, biz.IdempotencyRecordFailed, result)
		})
	}

	// 释放时占位已过期：无需处理，按已释放计
	e := newIdemEnv(t)
	tk := e.begin(t, e.request("k1", "{}"))
	e.store.steal()
	e.metrics.results = nil
	assert.Equal(t, biz.IdempotencyReleased, e.finish(t, tk, biz.IdempotencyOutcome{}))
	assert.Equal(t, []string{biz.IdempotencyReleased}, e.metrics.results)
	assert.Len(t, e.store.records, 1, "不删除其他请求的占位")
}

// TestIdempotencyFinishReleaseFailed：释放失败返回错误，但不计 record_failed（占位保留到租期结束，不会重复执行），也不计
// released。
func TestIdempotencyFinishReleaseFailed(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t)
	tk := e.begin(t, e.request("k1", "{}"))
	e.metrics.results = nil
	e.store.err["release"] = errValkey
	result, err := e.uc.Finish(context.Background(), tk, biz.IdempotencyOutcome{Response: biz.StoredResponse{Status: 400}})
	require.ErrorIs(t, err, errValkey)
	assert.Empty(t, result)
	assert.Empty(t, e.metrics.results, "不计 record_failed 与 released")
	assert.Len(t, e.store.records, 1, "占位保留到租期结束")
}

func (e *idemEnv) stealAll() { e.store.steal() }

func TestNewIdempotencyValidation(t *testing.T) {
	t.Parallel()
	e := newIdemEnv(t)
	cfg := biz.IdempotencyConfig{TTL: time.Hour, MaxResponseBytes: 1}
	_, err := biz.NewIdempotency(nil, e.budget, e.metrics, e.clock, cfg)
	require.Error(t, err)
	_, err = biz.NewIdempotency(e.store, nil, e.metrics, e.clock, cfg)
	require.Error(t, err)
	_, err = biz.NewIdempotency(e.store, e.budget, e.metrics, e.clock, biz.IdempotencyConfig{TTL: time.Hour})
	require.Error(t, err)
	_, err = biz.NewIdempotency(e.store, e.budget, e.metrics, e.clock, biz.IdempotencyConfig{MaxResponseBytes: 1})
	require.Error(t, err)
}
