package client

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

type stateSource struct {
	t      *testing.T
	tokens []string
	pages  []*iamv1.ListTenantStatesResponse
}

func (s *stateSource) ListTenantStates(ctx context.Context, r *iamv1.ListTenantStatesRequest, _ ...grpc.CallOption) (*iamv1.ListTenantStatesResponse, error) {
	s.t.Helper()
	_, ok := ctx.Deadline()
	assert.True(s.t, ok)
	_, ok = principal.Token(ctx)
	assert.False(s.t, ok)
	assert.Equal(s.t, int32(1000), r.GetPageSize())
	s.tokens = append(s.tokens, r.GetPageToken())
	if len(s.pages) == 0 {
		return nil, context.DeadlineExceeded
	}
	page := s.pages[0]
	s.pages = s.pages[1:]
	return page, nil
}

func TestIAMListStates(t *testing.T) {
	t.Parallel()
	ctx := principal.WithToken(t.Context(), "user")
	a, b := idgen.New(), idgen.New()
	one := &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{{
		TenantId: a.String(), StorageTier: iamv1.StorageTier_STORAGE_TIER_D30, AggregateVersion: 12,
	}}, NextPageToken: "pg2"}
	two := &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{{
		TenantId: b.String(), StorageTier: iamv1.StorageTier_STORAGE_TIER_D1095, AggregateVersion: 150,
	}}}
	source := &stateSource{t: t, pages: []*iamv1.ListTenantStatesResponse{one, two}}
	iam := IAM{Client: source}
	got, err := iam.ListStates(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"", "pg2"}, source.tokens)
	assert.Equal(t, []route.State{{TenantID: a, Tier: "d30", Version: 12}, {TenantID: b, Tier: "d1095", Version: 150}}, got)
	for _, pages := range [][]*iamv1.ListTenantStatesResponse{
		{one},
		{one, one},
		{one, {NextPageToken: "pg3"}, one},
		{one, {TenantStates: []*iamv1.TenantState{{}}}},
		{one, {TenantStates: []*iamv1.TenantState{{TenantId: b.String(), AggregateVersion: 2, StorageTier: 99}}}},
	} {
		source.pages = pages
		got, err = iam.ListStates(ctx)
		require.Error(t, err)
		assert.Nil(t, got)
	}
}
