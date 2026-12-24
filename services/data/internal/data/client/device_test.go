package client

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type deviceRPC struct {
	request  *devicev1.ResolveDeviceTargetsRequest
	response *devicev1.ResolveDeviceTargetsResponse
	token    bool
	err      error
}

func (d *deviceRPC) ResolveDeviceTargets(ctx context.Context, r *devicev1.ResolveDeviceTargetsRequest, _ ...grpc.CallOption) (*devicev1.ResolveDeviceTargetsResponse, error) {
	d.request = r
	_, d.token = principal.Token(ctx)
	return d.response, d.err
}

func TestDeviceResolver(t *testing.T) {
	ctx := principal.WithToken(t.Context(), "upstream")
	id, pid := idgen.New(), idgen.New()
	rpc := &deviceRPC{response: &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{{DeviceId: id.String(), ProductId: pid.String()}}}}
	d := Devices{RPC: rpc}
	a := query.Actor{TenantID: idgen.New(), Scope: query.Scope{DataScope: principal.ScopeSelf, Creator: "user:" + idgen.NewString(), DepartmentIDs: []string{idgen.NewString()}}}
	ids := []uuid.UUID{id, idgen.New()}
	got, err := d.Lookup(ctx, a, ids)
	require.NoError(t, err)
	require.Equal(t, map[uuid.UUID]uuid.UUID{id: pid}, got)
	require.False(t, rpc.token)
	require.Equal(t, a.TenantID.String(), rpc.request.TenantId)
	require.Equal(t, a.Scope.DepartmentIDs, rpc.request.Scope.DepartmentIds)
	require.Equal(t, a.Scope.Creator, rpc.request.Scope.Creator)
	require.Equal(t, iamv1.DataScope_DATA_SCOPE_SELF, rpc.request.Scope.DataScope)
	require.Equal(t, []string{id.String(), ids[1].String()}, rpc.request.GetDeviceIds().GetDeviceIds())
	require.EqualValues(t, 1000, rpc.request.PageSize)
	for _, bad := range []*devicev1.ResolveDeviceTargetsResponse{nil, {NextPageToken: "more"}, {Targets: []*devicev1.DeviceTarget{nil}}} {
		rpc.response = bad
		_, err = d.Lookup(ctx, a, ids)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	for _, cause := range []error{biz.ErrRateLimited, biz.ErrUnavailable, context.DeadlineExceeded} {
		rpc.err = cause
		_, err = d.Lookup(ctx, a, ids)
		require.ErrorIs(t, err, cause)
	}
}

type deviceDirectories struct {
	key, dirKey    productclient.Key
	minimum        int64
	cfgErr, dirErr error
}

func (d *deviceDirectories) Config(_ context.Context, k productclient.Key) (*productv1.ProductConfig, error) {
	d.key = k
	return &productv1.ProductConfig{ThingModelVersion: 12}, d.cfgErr
}

func (d *deviceDirectories) Directory(_ context.Context, tenant, pid uuid.UUID, v int64) (schema.Directory, error) {
	d.dirKey, d.minimum = productclient.ByID(tenant, pid), v
	return schema.Directory{"temp": {ID: "temp"}}, d.dirErr
}

func TestDeviceCatalog(t *testing.T) {
	tenant, pid := idgen.New(), idgen.New()
	src := &deviceDirectories{}
	c := DeviceCatalog{Configs: src, Schemas: src}
	got, err := c.Directory(t.Context(), tenant, pid)
	require.NoError(t, err)
	require.Contains(t, got, "temp")
	require.Equal(t, productclient.ByID(tenant, pid), src.key)
	require.Equal(t, src.key, src.dirKey)
	require.EqualValues(t, 12, src.minimum)
	for _, p := range []*error{&src.cfgErr, &src.dirErr} {
		*p = schema.ErrProductNotFound
		got, err = c.Directory(t.Context(), tenant, pid)
		require.NoError(t, err)
		require.Nil(t, got)
		*p = context.DeadlineExceeded
		_, err = c.Directory(t.Context(), tenant, pid)
		require.ErrorIs(t, err, biz.ErrUnavailable)
		*p = nil
	}
}
