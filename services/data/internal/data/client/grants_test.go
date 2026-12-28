package client

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
)

type grantStub struct {
	req   *iamv1.BatchCheckGrantsRequest
	resp  *iamv1.BatchCheckGrantsResponse
	token bool
}

func (f *grantStub) BatchCheckGrants(ctx context.Context, req *iamv1.BatchCheckGrantsRequest) (
	*iamv1.BatchCheckGrantsResponse, error,
) {
	f.req = req
	_, f.token = principal.Token(ctx)
	return f.resp, nil
}

func TestGrantBoundary(t *testing.T) {
	g := grant.Snapshot{ID: idgen.New(), TenantID: idgen.New(), Type: principal.TypeUser, Permissions: []string{grant.Status}}
	x := &iamv1.GrantResult{
		CheckId: 1, Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, PrincipalEpoch: 4,
		Scope: iamv1.DataScope_DATA_SCOPE_SELF, Allowed: true, Uv: 8,
	}
	f := &grantStub{resp: &iamv1.BatchCheckGrantsResponse{
		TenantId: g.TenantID.String(), Enabled: true,
		Results: []*iamv1.GrantResult{x}, TenantEpoch: 3, GrantEpoch: 5, OrgTreeVersion: 6, Pv: 7,
	}}
	c := Grants{Client: f}
	ctx := principal.WithToken(t.Context(), "opaque")
	current, err := c.Check(ctx, g)
	require.NoError(t, err)
	require.Nil(t, f.req.Checks[0].ExpectedEpochs)
	require.Equal(t, g.Creator(), current.Scope.Creator)
	require.False(t, f.token)
	x.Allowed = false
	_, err = c.Check(ctx, current)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	require.EqualValues(t, 4, f.req.Checks[0].ExpectedEpochs.PrincipalEpoch)
	x.CheckId = 2
	_, err = c.Check(ctx, g)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.resp = nil
	_, err = c.Check(ctx, g)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}
