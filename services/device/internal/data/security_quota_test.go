package data

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/quota"
)

type quotaStub struct {
	ids      []string
	response *iamv1.BatchGetTenantQuotasResponse
	err      error
}

func (q *quotaStub) BatchGetTenantQuotas(_ context.Context, req *iamv1.BatchGetTenantQuotasRequest) (
	*iamv1.BatchGetTenantQuotasResponse, error,
) {
	q.ids = req.GetTenantIds()
	return q.response, q.err
}

func TestDeviceLimitsByTenant(t *testing.T) {
	t.Parallel()
	a, b := idgen.New(), idgen.New()
	q := &quotaStub{response: &iamv1.BatchGetTenantQuotasResponse{Quotas: []*iamv1.TenantQuota{
		{TenantId: b.String(), Quotas: map[string]int64{quota.DevicesPerTenant: 123, quota.ProductsPerTenant: 456}},
	}}}
	read := NewDeviceLimits(q)
	ids := []uuid.UUID{a, b}
	values, err := read(t.Context(), ids)
	require.NoError(t, err)
	require.Equal(t, []string{a.String(), b.String()}, q.ids)
	require.Equal(t, map[uuid.UUID]int64{b: 123}, values)
	q.response.Quotas[0].TenantId = "invalid"
	_, err = read(t.Context(), ids)
	require.Error(t, err)
	q.err = errors.New("IAM 不可用")
	_, err = read(t.Context(), ids)
	require.ErrorIs(t, err, q.err)
}
