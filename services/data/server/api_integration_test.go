//go:build integration

package server

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

type visibleDevices struct {
	devicev1.UnimplementedInternalServiceServer
	tenant, product, device string
}

func (d *visibleDevices) ResolveDeviceTargets(_ context.Context, req *devicev1.ResolveDeviceTargetsRequest) (
	*devicev1.ResolveDeviceTargetsResponse, error,
) {
	list := &devicev1.ResolveDeviceTargetsResponse{}
	if req.GetTenantId() == d.tenant && slices.Contains(req.GetDeviceIds().GetDeviceIds(), d.device) {
		list.Targets = []*devicev1.DeviceTarget{{DeviceId: d.device, ProductId: d.product}}
	}
	return list, nil
}

func (m *sourceModels) ResolveProductConfig(_ context.Context, req *productv1.ResolveProductConfigRequest) (
	*productv1.ProductConfig, error,
) {
	if m.down.Load() {
		return nil, status.Error(codes.Unavailable, "product offline")
	}
	return &productv1.ProductConfig{
		TenantId: req.GetProduct().GetTenantId(), ProductId: req.GetProduct().GetProductId(), ProductKey: "abcdefghijk",
		ThingModelVersion: m.version.Load(), Revision: m.version.Load(),
	}, nil
}

func (r *writerRig) caller(t *testing.T, p *principal.Principal) context.Context {
	t.Helper()
	token, _, err := r.issuer.Issue(p)
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, token)
}

func (r *writerRig) checkAPI(t *testing.T, query *runningUnit) {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+query.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	for _, scopes := range [][]string{nil, {"data:property:read"}} {
		ctx := r.caller(t, &principal.Principal{Type: principal.TypeService, ID: "apigw", Scopes: scopes})
		for _, desc := range []grpc.ServiceDesc{
			datav1.DlqReplayTaskService_ServiceDesc, datav1.DlqMessageService_ServiceDesc,
			datav1.DeviceLogService_ServiceDesc, datav1.MessageTraceService_ServiceDesc, datav1.PropertyService_ServiceDesc,
		} {
			for _, method := range desc.Methods {
				path := "/" + desc.ServiceName + "/" + method.MethodName
				err := conn.Invoke(ctx, path, new(emptypb.Empty), new(emptypb.Empty))
				assert.Equal(t, codes.PermissionDenied, status.Code(err), path)
			}
		}
	}
	props := datav1.NewPropertyServiceClient(conn)
	base := "devices/" + r.device.String()
	latest := &datav1.GetLatestPropertiesRequest{Name: base + "/latestProperties"}
	p := &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: r.tenant.String(),
		DataScope: principal.ScopeAll, PlatformAdmin: true,
	}
	ctx := r.caller(t, p)
	resp, err := props.GetLatestProperties(ctx, latest)
	require.NoError(t, err)
	assert.False(t, resp.GetIncomplete())
	assert.Len(t, resp.GetSamples(), 3)
	page, err := props.ListPropertyRecords(ctx, &datav1.ListPropertyRecordsRequest{
		Parent: base, PropertyIds: []string{"rpm", "text", "voltage"},
		StartTime: timestamppb.New(time.Now().Add(-time.Hour)), EndTime: timestamppb.Now(),
	})
	require.NoError(t, err)
	assert.Len(t, page.GetPropertyRecords(), 4)
	p.TenantID = idgen.NewString()
	_, err = props.GetLatestProperties(r.caller(t, p), latest)
	assert.Equal(t, codes.NotFound, status.Code(err))
	p.PlatformAdmin = false
	_, err = props.GetLatestProperties(r.caller(t, p), latest)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}
