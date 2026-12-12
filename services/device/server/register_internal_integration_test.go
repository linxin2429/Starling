//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 本文件是 InternalService 的模块内装配集成测试（T2 的 CountProductDevices；T6 只追加用例）。

// serviceCtx 返回以签发方 s 的服务身份调用的 context。
func serviceCtx(t *testing.T, s *testutil.Signer) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, serviceToken(t, s))
}

// TestCountProductDevices 覆盖 P-N-1 的 device 部分：主体为 SERVICE(product) 时返回产品下未删除的设备数（产品不存在为 0、
// 不计他租户与已删除的设备）；未登记的服务、白名单外的服务与用户主体被拒，调用按调用方计数。
func TestCountProductDevices(t *testing.T) {
	e := newDevEnv(t)
	internal := devicev1.NewInternalServiceClient(e.conn)
	tenant, other := idgen.New(), idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	devices := []string{
		e.create(t, ctx, product, "dev-0001").GetDevice().GetName(),
		e.create(t, ctx, product, "dev-0002").GetDevice().GetName(),
		e.create(t, ctx, product, "dev-0003").GetDevice().GetName(),
	}
	_, err := e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: devices[0]})
	require.NoError(t, err)
	otherProduct := e.putProduct(other, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)
	e.create(t, e.user(t, other, "", principal.ScopeAll), otherProduct, "dev-0001")

	count := func(tenant, product uuid.UUID) (int64, error) {
		resp, err := internal.CountProductDevices(serviceCtx(t, e.productSv), &devicev1.CountProductDevicesRequest{
			TenantId: tenant.String(), ProductId: product.String(),
		})
		return resp.GetDeviceCount(), err
	}
	n, err := count(tenant, product)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n, "只计未删除的设备")
	n, err = count(tenant, idgen.New())
	require.NoError(t, err)
	assert.Zero(t, n, "产品不存在为 0，不报错")
	n, err = count(other, product)
	require.NoError(t, err)
	assert.Zero(t, n, "租户来自请求参数，只在该租户内读取")
	_, err = e.admin.Exec(t.Context(), `UPDATE device_product_state SET tombstone_time = now(),
product_delete_time = now() WHERE product_id = $1`, product)
	require.NoError(t, err)
	n, err = count(tenant, product)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n, "墓碑产品下保留的设备照常计数")

	req := &devicev1.CountProductDevicesRequest{TenantId: tenant.String(), ProductId: product.String()}
	for name, c := range map[string]context.Context{
		"unregistered_service": serviceCtx(t, e.rogue),
		"service_not_allowed":  serviceCtx(t, e.data),
		"user":                 ctx,
	} {
		_, err := internal.CountProductDevices(c, req)
		assert.Equal(t, errorx.ReasonPermissionDenied, reasonOfErr(err), name)
	}
	_, body := e.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_device_internal_calls_total{caller="product",`+
		`method="/iot.device.v1.InternalService/CountProductDevices",result="allowed"} 4`)
	assert.Contains(t, body, `iot_device_internal_calls_total{caller="unknown",`+
		`method="/iot.device.v1.InternalService/CountProductDevices",result="denied"} 1`)
	assert.Contains(t, body, `iot_device_internal_calls_total{caller="data",`+
		`method="/iot.device.v1.InternalService/CountProductDevices",result="denied"} 1`)
}
