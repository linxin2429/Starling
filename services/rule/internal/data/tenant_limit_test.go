package data

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/quota"
)

type quotaRPC struct {
	grpc.ClientConnInterface
	t     *testing.T
	calls int
	err   error
}

func (c *quotaRPC) Invoke(ctx context.Context, method string, req, out any, _ ...grpc.CallOption) error {
	c.calls++
	checkAccessService(ctx, c.t)
	require.Equal(c.t, iamv1.InternalService_BatchGetTenantQuotas_FullMethodName, method)
	if c.err != nil {
		return c.err
	}
	ids := req.(*iamv1.BatchGetTenantQuotasRequest).GetTenantIds()
	require.Len(c.t, ids, 1)
	values := make(map[string]int64)
	for _, key := range quota.Keys() {
		values[key] = 1
	}
	values[quota.RulesPerTenant] = 20
	values[quota.SubscriptionsPerTenant] = 10
	out.(*iamv1.BatchGetTenantQuotasResponse).Quotas = []*iamv1.TenantQuota{{
		TenantId: ids[0], Plan: "plans/standard", Revision: 1, Quotas: values,
	}}
	return nil
}

func TestTenantLimitAccess(t *testing.T) {
	ctx := scopeTokenContext(t)
	c := &quotaRPC{t: t}
	cache, err := iamclient.NewQuotaCache(iamclient.New(c), iamclient.QuotaCacheOptions{
		Keys: []string{quota.RulesPerTenant, quota.SubscriptionsPerTenant},
	})
	require.NoError(t, err)
	a := Access{Quotas: cache}
	_, err = a.TenantLimit(ctx, "", quota.RulesPerTenant)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	require.Zero(t, c.calls)
	tenant := idgen.NewString()
	rules, err := a.TenantLimit(ctx, tenant, quota.RulesPerTenant)
	require.NoError(t, err)
	require.Equal(t, int64(20), rules)
	subs, err := a.TenantLimit(ctx, tenant, quota.SubscriptionsPerTenant)
	require.NoError(t, err)
	require.Equal(t, int64(10), subs)
	require.Equal(t, 1, c.calls)

	c.err = errors.New("限额服务暂时不可用")
	cache.Reset()
	prior, err := a.TenantLimit(ctx, tenant, quota.RulesPerTenant)
	require.NoError(t, err)
	require.Equal(t, rules, prior)
	require.Equal(t, 2, c.calls)
	_, err = a.TenantLimit(ctx, idgen.NewString(), quota.RulesPerTenant)
	require.ErrorIs(t, err, c.err)
	require.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
}
