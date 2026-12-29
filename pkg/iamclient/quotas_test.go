package iamclient

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/quota"
)

const quotaTenantB = "0190f3c2-7a4b-7c3d-8e5f-0123456789ac"

type quotaRPC struct {
	iamv1.InternalServiceClient
	mu     sync.Mutex
	calls  [][]string
	answer func(ctx context.Context, ids []string, attempt int) (*iamv1.BatchGetTenantQuotasResponse, error)
}

func (r *quotaRPC) BatchGetTenantQuotas(ctx context.Context, req *iamv1.BatchGetTenantQuotasRequest,
	_ ...grpc.CallOption,
) (*iamv1.BatchGetTenantQuotasResponse, error) {
	if _, ok := principal.Token(ctx); ok {
		return nil, errors.New("透传了调用者的主体令牌")
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("未设置限额读取截止时间")
	}
	r.mu.Lock()
	r.calls = append(r.calls, slices.Clone(req.GetTenantIds()))
	attempt := len(r.calls)
	r.mu.Unlock()
	return r.answer(ctx, req.GetTenantIds(), attempt)
}

func (r *quotaRPC) history() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func quotaAnswer(ids []string, revision int64) *iamv1.BatchGetTenantQuotasResponse {
	var resp iamv1.BatchGetTenantQuotasResponse
	// IAM 不承诺按请求顺序返回。
	for _, id := range slices.Backward(ids) {
		values := make(map[string]int64)
		for _, key := range quota.Keys() {
			values[key] = 11
		}
		values[quota.DevicesPerTenant] = revision * 100
		resp.Quotas = append(resp.Quotas, &iamv1.TenantQuota{TenantId: id, Plan: "plans/standard", Quotas: values, Revision: revision})
	}
	return &resp
}

func (r *fakeIAM) BatchGetTenantQuotas(ctx context.Context, req *iamv1.BatchGetTenantQuotasRequest,
) (*iamv1.BatchGetTenantQuotasResponse, error) {
	r.record(ctx)
	return quotaAnswer(req.GetTenantIds(), 1), nil
}

func TestBatchGetTenantQuotas(t *testing.T) {
	t.Parallel()
	e := newIAMEnv(t)
	ctx := principal.WithToken(t.Context(), e.userToken)
	req := &iamv1.BatchGetTenantQuotasRequest{TenantIds: []string{tenantA, quotaTenantB}}
	result, err := e.client.BatchGetTenantQuotas(ctx, req)
	require.NoError(t, err)
	require.True(t, proto.Equal(quotaAnswer(req.GetTenantIds(), 1), result))
	require.Equal(t, principal.TypeService, e.fake.last().Type)
	require.Equal(t, "device", e.fake.last().ID)

	for _, bad := range []*iamv1.BatchGetTenantQuotasRequest{
		nil,
		{},
		{TenantIds: []string{tenantA, tenantA}},
		{TenantIds: []string{"bad"}},
		{TenantIds: []string{uuid.Nil().String()}},
		{TenantIds: []string{strings.ToUpper(tenantA)}},
		{TenantIds: make([]string, 101)},
	} {
		_, err = e.client.BatchGetTenantQuotas(ctx, bad)
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}

	for _, tc := range []struct {
		name   string
		mutate func(*iamv1.BatchGetTenantQuotasResponse)
	}{
		{"cross tenant", func(r *iamv1.BatchGetTenantQuotasResponse) { r.Quotas[0].TenantId = deptA }},
		{"duplicate", func(r *iamv1.BatchGetTenantQuotasResponse) { r.Quotas[0].TenantId = r.Quotas[1].TenantId }},
		{"invalid limit", func(r *iamv1.BatchGetTenantQuotasResponse) { r.Quotas[0].Quotas[quota.SubDevicesPerGateway] = 1501 }},
		{"missing key", func(r *iamv1.BatchGetTenantQuotasResponse) { delete(r.Quotas[1].Quotas, quota.UsersPerTenant) }},
		{"malformed", func(r *iamv1.BatchGetTenantQuotasResponse) { r.Quotas[0] = nil }},
		{"invalid revision", func(r *iamv1.BatchGetTenantQuotasResponse) { r.Quotas[1].Revision = 0 }},
		{"invalid plan", func(r *iamv1.BatchGetTenantQuotasResponse) { r.Quotas[1].Plan = "basic" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &quotaRPC{answer: func(_ context.Context, ids []string, _ int) (*iamv1.BatchGetTenantQuotasResponse, error) {
				resp := quotaAnswer(ids, 1)
				tc.mutate(resp)
				return resp, nil
			}}
			resp, err := (&Client{rpc: rpc}).BatchGetTenantQuotas(ctx, req)
			require.Nil(t, resp)
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		})
	}
}

func TestQuotaOptions(t *testing.T) {
	t.Parallel()
	client := &Client{rpc: &quotaRPC{}}
	for _, opts := range []QuotaCacheOptions{
		{},
		{Keys: []string{"not_a_quota"}},
		{Keys: quota.Keys(), TTL: time.Second},
		{Keys: quota.Keys(), TTL: 11 * time.Minute},
		{Keys: quota.Keys(), Capacity: 999},
		{Keys: quota.Keys(), Capacity: 200001},
	} {
		_, err := NewQuotaCache(client, opts)
		require.Error(t, err)
	}
	reg := prometheus.NewRegistry()
	opts := QuotaCacheOptions{Keys: []string{quota.DevicesPerTenant, quota.DevicesPerTenant}, Registerer: reg}
	c, err := NewQuotaCache(client, opts)
	require.NoError(t, err)
	opts.Keys[0] = quota.AppsPerTenant
	require.Equal(t, []string{quota.DevicesPerTenant}, c.keys)
	require.Equal(t, 5*time.Minute, c.ttl)
	require.Equal(t, 20000, cap(c.queue))
	require.Equal(t, "iam-quota-cache", c.Name())
	require.Equal(t, "dom.iam.tenant.updated", c.Subject())
	require.Equal(t, 5, testutil.CollectAndCount(c.lookups, "iot_iamclient_quota_lookups_total"))
	_, err = NewQuotaCache(client, opts)
	require.ErrorContains(t, err, "注册")
	_, err = c.Get(t.Context(), uuid.Nil())
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, ok := c.Peek(uuid.Nil())
	require.False(t, ok)
}

func cacheForTest(t *testing.T, rpc *quotaRPC) (*QuotaCache, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	cache, err := NewQuotaCache(&Client{rpc: rpc, clk: clk}, QuotaCacheOptions{
		Keys:  []string{quota.DevicesPerTenant, quota.SubDevicesPerGateway},
		Clock: clk, Capacity: 1000,
	})
	require.NoError(t, err)
	return cache, clk
}

func quotaMessage(t *testing.T, tenant string, version int64, fields ...string) *mq.Message {
	t.Helper()
	payload, err := anypb.New(&iamv1.TenantUpdatedPayload{Plan: "plans/basic", ChangedFields: fields})
	require.NoError(t, err)
	data, err := proto.Marshal(&eventv1.DomainEvent{
		Type: "iam.tenant.updated", Source: "iam", TenantId: tenant, Payload: payload, AggregateVersion: version,
	})
	require.NoError(t, err)
	return &mq.Message{Subject: SubjectTenantUpdated, Header: nats.Header{
		mq.HeaderType: {TypeTenantUpdated}, mq.HeaderTenant: {tenant}, mq.HeaderSource: {"/iot/iam"},
	}, Data: data}
}

func TestQuotaCacheExpiryAndBroadcast(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		return quotaAnswer(ids, int64(n)), nil
	}}
	c, clk := cacheForTest(t, rpc)
	a, b := uuid.MustParse(tenantA), uuid.MustParse(quotaTenantB)
	check := func(id uuid.UUID, rev int64) {
		t.Helper()
		q, err := c.Get(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "plans/standard", q.Plan)
		require.Equal(t, rev, q.Revision)
		require.Equal(t, rev*100, q.Limit(quota.DevicesPerTenant))
		require.Zero(t, q.Limit(quota.UsersPerTenant), "只保留所需键")
	}
	check(a, 1)
	check(b, 2)
	clk.Advance(269 * time.Second)
	check(a, 1)
	bad := quotaMessage(t, tenantA, 2, "plan")
	bad.Header[mq.HeaderTenant] = []string{quotaTenantB}
	require.Error(t, c.Handle(ctx, bad))
	require.Error(t, c.Handle(ctx, quotaMessage(t, uuid.Nil().String(), 2, "plan")))
	require.ErrorIs(t, c.Handle(ctx, quotaMessage(t, tenantA, 7, "storage_tier", "display_name")), errIgnored)
	check(a, 1)
	for i, field := range []string{"plan", "quota_overrides"} {
		require.NoError(t, c.Handle(ctx, quotaMessage(t, tenantA, int64(i+2), "storage_tier", field)))
	}
	require.Len(t, rpc.history(), 2, "广播本身不触发读取")
	check(a, 3)
	check(b, 2)
	clk.Advance(61 * time.Second)
	check(b, 4)
	check(a, 3)
	c.Reset()
	require.Len(t, rpc.history(), 4, "重连不立即遍历回源")
	check(b, 5)
	check(a, 6)
}

func TestQuotaCacheNegativeAndColdFailure(t *testing.T) {
	t.Parallel()
	a := uuid.MustParse(tenantA)
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		switch n {
		case 1:
			return &iamv1.BatchGetTenantQuotasResponse{}, nil
		case 2:
			return nil, context.DeadlineExceeded
		case 3:
			return nil, nil
		case 4:
			resp := quotaAnswer(ids, 2)
			delete(resp.Quotas[0].Quotas, quota.DevicesPerTenant)
			resp.Quotas[0].Quotas["new_key"] = 20
			return resp, nil
		case 5:
			resp := quotaAnswer(ids, 2)
			resp.Quotas[0].Quotas[quota.SubDevicesPerGateway] = 1501
			return resp, nil
		}
		return quotaAnswer(ids, 3), nil
	}}
	c, clk := cacheForTest(t, rpc)
	for i, step := range []time.Duration{0, 29 * time.Second, time.Second, 0, time.Second, 2 * time.Second, 4 * time.Second} {
		clk.Advance(step)
		_, err := c.Get(t.Context(), a)
		if i < 2 {
			require.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))
		} else {
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		}
		_, ok := c.Peek(a)
		require.False(t, ok)
	}
	require.Len(t, rpc.history(), 5)
	clk.Advance(8 * time.Second)
	q, err := c.Get(t.Context(), a)
	require.NoError(t, err)
	require.Equal(t, int64(3), q.Revision)
}

func TestQuotaCacheStaleBackoff(t *testing.T) {
	t.Parallel()
	a := uuid.MustParse(tenantA)
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		switch n {
		case 1:
			return quotaAnswer(ids, 2), nil
		case 9:
			return quotaAnswer(ids, 12), nil
		default:
			return nil, context.DeadlineExceeded
		}
	}}
	c, clk := cacheForTest(t, rpc)
	q, err := c.Get(t.Context(), a)
	require.NoError(t, err)
	clk.Advance(48 * time.Hour)
	for i, seconds := range []time.Duration{1, 2, 4, 8, 16, 30, 30} {
		old, err := c.Get(t.Context(), a)
		require.NoError(t, err)
		require.Equal(t, q, old)
		clk.Advance(seconds*time.Second - time.Nanosecond)
		old, err = c.Get(t.Context(), a)
		require.NoError(t, err)
		require.Equal(t, q, old)
		require.Len(t, rpc.history(), i+2)
		clk.Advance(time.Nanosecond)
	}
	require.Equal(t, float64(14), testutil.ToFloat64(c.lookups.WithLabelValues("stale")))
	got, err := c.Get(t.Context(), a)
	require.NoError(t, err)
	require.Equal(t, int64(12), got.Revision)
}

func TestQuotaCacheConfirmsRegression(t *testing.T) {
	t.Parallel()
	a := uuid.MustParse(tenantA)
	var cache *QuotaCache
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		if n == 3 {
			observed, ok := cache.Peek(a)
			require.True(t, ok)
			require.Equal(t, int64(7), observed.Revision, "第一次发现倒退时保留原值")
		}
		return quotaAnswer(ids, []int64{7, 6, 3, 2, 8}[n-1]), nil
	}}
	cache, _ = cacheForTest(t, rpc)
	for _, rev := range []int64{7, 3, 8} {
		cache.Reset()
		q, err := cache.Get(t.Context(), a)
		require.NoError(t, err)
		require.Equal(t, rev, q.Revision)
	}
	require.Len(t, rpc.history(), 5)
	require.Equal(t, float64(1), testutil.ToFloat64(cache.lookups.WithLabelValues("regressed")))
}

func TestQuotaCacheBroadcastOrder(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	a := uuid.MustParse(tenantA)
	var c *QuotaCache
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		switch n {
		case 1:
			return quotaAnswer(ids, 8), nil
		case 2:
			return nil, context.DeadlineExceeded
		case 3:
			// 已收到版本 11 的更新，旧广播不能使本次回源结果仍然过期。
			for _, v := range []int64{7, 8, 10, 11} {
				require.ErrorIs(t, c.Handle(ctx, quotaMessage(t, tenantA, v, "plan")), errIgnored)
			}
		}
		return quotaAnswer(ids, 11), nil
	}}
	c, _ = cacheForTest(t, rpc)
	check := func(revision int64) {
		t.Helper()
		q, err := c.Get(ctx, a)
		require.NoError(t, err)
		require.Equal(t, revision, q.Revision)
	}
	require.ErrorIs(t, c.Handle(ctx, quotaMessage(t, quotaTenantB, 2, "plan")), errIgnored)
	check(8)
	require.Error(t, c.Handle(ctx, quotaMessage(t, tenantA, 0, "plan")))
	for _, v := range []int64{7, 8} {
		require.ErrorIs(t, c.Handle(ctx, quotaMessage(t, tenantA, v, "plan")), errIgnored)
	}
	check(8)
	require.Len(t, rpc.history(), 1, "不大于主库已确认版本的广播不应使条目过期")
	require.NoError(t, c.Handle(ctx, quotaMessage(t, tenantA, 10, "plan")))
	check(8)
	for _, v := range []int64{10, 9, 8} {
		require.ErrorIs(t, c.Handle(ctx, quotaMessage(t, tenantA, v, "quota_overrides")), errIgnored)
		check(8)
	}
	require.Len(t, rpc.history(), 2, "重复和乱序广播不应取消失败退避")
	require.NoError(t, c.Handle(ctx, quotaMessage(t, tenantA, 11, "quota_overrides")))
	check(11)
	check(11)
	require.Len(t, rpc.history(), 3, "新版本立即复核，复核期间的旧广播不触发额外查询")
}

func TestQuotaCacheColdBroadcastAndRecovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var c *QuotaCache
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		if n == 1 {
			return nil, context.DeadlineExceeded
		}
		if n == 3 {
			require.NoError(t, c.Handle(ctx, quotaMessage(t, tenantA, 10, "quota_overrides")))
		}
		return quotaAnswer(ids, []int64{0, 8, 4, 3, 5}[n-1]), nil
	}}
	a := uuid.MustParse(tenantA)
	c, _ = cacheForTest(t, rpc)
	_, err := c.Get(ctx, a)
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	for _, rev := range []int64{8, 9, 5} {
		require.NoError(t, c.Handle(ctx, quotaMessage(t, tenantA, rev, "plan")))
		q, err := c.Get(ctx, a)
		require.NoError(t, err)
		want := rev
		if rev == 9 {
			want = 3 // 两次查询确认主库倒退，应以新版本为准。
		}
		require.Equal(t, want, q.Revision)
	}
	require.Len(t, rpc.history(), 5)
}
