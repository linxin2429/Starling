package client

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func TestStrongTargets(t *testing.T) {
	id, pid := idgen.New(), idgen.New()
	a := query.Actor{TenantID: idgen.New(), Scope: query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true, OrgTreeVersion: 12}}
	target := &devicev1.DeviceTarget{DeviceId: id.String(), ProductId: pid.String(), CreateTime: timestamppb.New(time.UnixMilli(500)), Disabled: new(false)}
	rpc := &deviceRPC{response: &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{target}}}
	v := query.NewVisibility(Devices{RPC: rpc}, time.Second, clock.Real())
	defer v.Close()
	ctx := t.Context()
	ids := []uuid.UUID{id}
	got, err := v.Resolve(ctx, a, ids, pid)
	require.NoError(t, err)
	require.Equal(t, []query.Target{{DeviceID: id, ProductID: pid}}, got)
	require.True(t, rpc.request.RequireCurrentScope)
	require.EqualValues(t, 12, rpc.request.ExpectedOrgTreeVersion)
	_, err = v.Current(ctx, a, ids, idgen.New())
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	rpc.response.ExcludedCount = 1
	ids = []uuid.UUID{id, idgen.New()}
	_, err = v.Current(ctx, a, ids, pid)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
	page, err := v.Select(ctx, a, query.Selection{IDs: ids})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, int64(500), page.Items[0].CreatedAt.UnixMilli())
	rpc.response.ExcludedCount = 0
	sel := query.Selection{IDs: ids[:1], Connectivity: true}
	_, err = v.Select(ctx, a, sel)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	for rank, state := range []devicev1.DeviceConnectivity_State{0, 1, 3, 2} {
		target.Connectivity = &devicev1.DeviceConnectivity{State: state}
		if rank > 0 {
			target.Connectivity.Epoch = 99
			target.Connectivity.ChangeTime = timestamppb.New(time.UnixMilli(12345))
		}
		page, err = v.Select(ctx, a, sel)
		require.NoError(t, err)
		require.EqualValues(t, rank, page.Items[0].Rank)
		require.True(t, rpc.request.IncludeConnectivity)
	}
	sel = query.Selection{Enumerate: true, PageSize: 100, ProductKey: "pk1", PageToken: "token"}
	rpc.response.NextPageToken = "page"
	page, err = v.Select(ctx, a, sel)
	require.NoError(t, err)
	require.Equal(t, "page", page.Next)
	require.Equal(t, "token", rpc.request.PageToken)
	require.Equal(t, `product_key = "pk1"`, rpc.request.GetFilter())
	sel.ProductKey = ""
	_, err = v.Select(ctx, a, sel)
	require.NoError(t, err)
	require.Contains(t, rpc.request.GetFilter(), "STATE_DISABLED")
	sel.ProductKey = "invalid\""
	_, err = v.Select(ctx, a, sel)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	a.Scope.RequireCurrent = false
	_, err = v.Select(ctx, a, sel)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}

func TestCurrentResponseChecks(t *testing.T) {
	id := idgen.New()
	target := &devicev1.DeviceTarget{DeviceId: id.String(), ProductId: idgen.NewString(), CreateTime: timestamppb.New(time.UnixMilli(0)), Disabled: new(true)}
	for _, resp := range []*devicev1.ResolveDeviceTargetsResponse{
		nil, {NextPageToken: "unexpected"}, {Targets: []*devicev1.DeviceTarget{nil}}, {Targets: []*devicev1.DeviceTarget{target, target}},
	} {
		_, err := currentPage(resp, query.Selection{IDs: []uuid.UUID{id, idgen.New()}}, 2)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	for _, c := range []*devicev1.DeviceConnectivity{{Epoch: 1}, {State: 4, Epoch: 1, ChangeTime: target.CreateTime}, {State: 1}} {
		require.False(t, readConnection(&query.Device{}, c))
	}
}
