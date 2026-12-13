package service

import (
	"context"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ResolveDeviceIdentity 实现 InternalService（第 6.12 节）：核对 (租户, productKey, deviceName) 对应的设备存在并在签发者的
// 范围快照内，返回产品 ID、设备 ID 与禁用标志（不含密钥）。
func (s *InternalService) ResolveDeviceIdentity(ctx context.Context, req *devicev1.ResolveDeviceIdentityRequest,
) (*devicev1.ResolveDeviceIdentityResponse, error) {
	tenantID, err := uuid.Parse(req.GetTenantId())
	if err != nil {
		return nil, biz.InvalidField("tenant_id", "须为 UUID")
	}
	scope, err := snapshotFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	id, err := s.identity.Resolve(ctx, biz.IdentityInput{
		TenantID: tenantID, ProductKey: req.GetProductKey(), DeviceName: req.GetDeviceName(), Scope: scope,
	})
	if err != nil {
		return nil, err
	}
	return &devicev1.ResolveDeviceIdentityResponse{
		ProductId: id.ProductID.String(), DeviceId: id.DeviceID.String(), Disabled: id.Disabled,
	}, nil
}
