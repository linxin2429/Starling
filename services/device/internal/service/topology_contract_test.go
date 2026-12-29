package service

import (
	"fmt"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestTopologyRequests(t *testing.T) {
	t.Parallel()
	name := "devices/" + convID.String()
	names := make([]string, 101)
	for i := range names {
		names[i] = "devices/" + idgen.NewString()
	}
	for _, tc := range []struct {
		members []string
		valid   bool
	}{
		{nil, false},
		{names[:1], true},
		{names[:100], true},
		{names, false},
		{[]string{names[0], names[0]}, false},
		{[]string{convID.String()}, false},
		{[]string{"devices/invalid"}, false},
	} {
		for _, m := range []proto.Message{
			&devicev1.AttachSubDevicesRequest{Name: name, SubDevices: tc.members},
			&devicev1.DetachSubDevicesRequest{Name: name, SubDevices: tc.members},
		} {
			assert.Equal(t, tc.valid, protovalidate.Validate(m) == nil, "%T 成员数 %d", m, len(tc.members))
		}
	}
	for _, size := range []int32{-1, 0, 1, 500, 501} {
		req := &devicev1.ListSubDevicesRequest{Parent: name, PageSize: size}
		assert.Equal(t, size >= 0 && size <= 500, protovalidate.Validate(req) == nil)
	}
	assert.Error(t, protovalidate.Validate(&devicev1.ListSubDevicesRequest{}))
	assert.Error(t, protovalidate.Validate(&devicev1.DetachSubDevicesRequest{Name: name, SubDevices: names[:1], RequestId: "bad"}))
}

func TestTopologyBatchLimits(t *testing.T) {
	t.Parallel()
	productKeys := make([]string, 51)
	devices := make([]*devicev1.BatchResolveSubDevicesRequest_Key, 51)
	for i := range productKeys {
		productKeys[i] = fmt.Sprintf("Star%04d", i)
		devices[i] = &devicev1.BatchResolveSubDevicesRequest_Key{ProductKey: productKeys[i], DeviceName: "sensor-1"}
	}
	for _, n := range []int{0, 1, 50, 51} {
		resolve := &devicev1.BatchResolveSubDevicesRequest{
			TenantId: convTenant.String(), GatewayId: convID.String(), Devices: devices[:n],
		}
		check := &devicev1.CheckAttachedProductsRequest{
			TenantId: convTenant.String(), GatewayId: convID.String(), ProductKeys: productKeys[:n],
		}
		assert.Equal(t, n > 0 && n <= 50, protovalidate.Validate(resolve) == nil)
		assert.Equal(t, n > 0 && n <= 50, protovalidate.Validate(check) == nil)
	}
	ids := make([]string, 1001)
	for i := range ids {
		ids[i] = idgen.NewString()
	}
	for _, n := range []int{0, 1, 1000, 1001} {
		get := &devicev1.BatchGetDeviceGatewaysRequest{TenantId: convTenant.String(), DeviceIds: ids[:n]}
		assert.Equal(t, n > 0 && n <= 1000, protovalidate.Validate(get) == nil)
	}
}

func TestTopologyResults(t *testing.T) {
	t.Parallel()
	for _, valid := range []proto.Message{
		&devicev1.BatchResolveSubDevicesResponse_Result{},
		&devicev1.BatchResolveSubDevicesResponse_Result{
			Found: true, DeviceId: convID.String(), ProductId: idgen.NewString(), Attached: true, Enabled: true, Revision: 1,
		},
		&devicev1.DeviceGateway{},
		&devicev1.DeviceGateway{Found: true, Revision: 1},
		&devicev1.DeviceGateway{Found: true, GatewayId: convID.String(), GatewayProductId: idgen.NewString(), Revision: 1},
	} {
		require.NoError(t, protovalidate.Validate(valid))
	}
	for _, invalid := range []proto.Message{
		&devicev1.BatchResolveSubDevicesResponse_Result{DeviceId: convID.String()},
		&devicev1.BatchResolveSubDevicesResponse_Result{Attached: true},
		&devicev1.BatchResolveSubDevicesResponse_Result{Found: true, Revision: 1},
		&devicev1.DeviceGateway{Revision: 1},
		&devicev1.DeviceGateway{Found: true},
		&devicev1.DeviceGateway{Found: true, GatewayId: convID.String(), Revision: 1},
		&devicev1.DeviceGateway{Found: true, GatewayProductId: convID.String(), Revision: 1},
	} {
		assert.Error(t, protovalidate.Validate(invalid), "%T", invalid)
	}
}
