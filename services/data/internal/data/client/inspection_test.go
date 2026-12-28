package client

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func TestInspectionDeviceBaseline(t *testing.T) {
	ctx := principal.WithToken(t.Context(), "incoming")
	tenant, id := idgen.New(), idgen.New()
	target := &devicev1.DeviceTarget{
		DeviceId: id.String(), ProductId: idgen.NewString(), Disabled: new(true),
		CreateTime: timestamppb.New(time.Unix(10, 0)),
	}
	rpc := &deviceRPC{response: &devicev1.ResolveDeviceTargetsResponse{
		Targets: []*devicev1.DeviceTarget{target}, NextPageToken: "next",
	}}
	d := Devices{RPC: rpc}
	page, err := d.BaselinePage(ctx, tenant, "first")
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, "next", page.Next)
	require.False(t, rpc.token)
	req := rpc.request
	require.Equal(t, tenant.String(), req.TenantId)
	require.Equal(t, iamv1.DataScope_DATA_SCOPE_ALL, req.Scope.DataScope)
	require.Equal(t, "state = STATE_DISABLED OR state != STATE_DISABLED", req.GetFilter())
	require.False(t, req.IncludeConnectivity)
	require.False(t, req.RequireCurrentScope)
	require.Equal(t, "first", req.PageToken)
	require.EqualValues(t, 1000, req.PageSize)
	_, err = d.BaselinePage(ctx, uuid.Nil, "")
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	_, err = d.BaselinePage(ctx, tenant, "next")
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	rpc.response.NextPageToken = ""
	a := query.Actor{TenantID: tenant, Scope: query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true}}
	sel := query.Selection{IDs: []uuid.UUID{id}, Connectivity: true}
	_, err = d.CurrentTargets(ctx, a, sel)
	require.Error(t, err)
	target.Connectivity = &devicev1.DeviceConnectivity{}
	page, err = d.CurrentTargets(ctx, a, sel)
	require.NoError(t, err)
	require.True(t, rpc.request.IncludeConnectivity && rpc.request.RequireCurrentScope)
	require.Equal(t, []string{id.String()}, rpc.request.GetDeviceIds().DeviceIds)
	require.Zero(t, page.Items[0].Epoch)
	rpc.response.ExcludedCount = 1
	_, err = d.BaselinePage(ctx, tenant, "first")
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	rpc.err = context.DeadlineExceeded
	_, err = d.BaselinePage(ctx, tenant, "first")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
