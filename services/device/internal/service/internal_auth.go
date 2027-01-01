package service

import (
	"context"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
)

// ResolveDeviceAuthContext 实现 InternalService（第 6.7 节）：按 (productKey, deviceName) 返回认证上下文（含 deviceSecret
// 明文，只给 connector）。设备或产品不存在、已删除、有墓碑一律返回 DEVICE_NOT_FOUND；解密失败返回 UNAVAILABLE。
func (s *InternalService) ResolveDeviceAuthContext(ctx context.Context, req *devicev1.ResolveDeviceAuthContextRequest,
) (*devicev1.DeviceAuthContext, error) {
	ac, err := s.auth.Resolve(ctx, req.GetProductKey(), req.GetDeviceName())
	if err != nil {
		return nil, err
	}
	return &devicev1.DeviceAuthContext{
		TenantId: ac.TenantID.String(), ProductId: ac.ProductID.String(), DeviceId: ac.DeviceID.String(),
		DeviceSecret: ac.Secret, Disabled: ac.Disabled, Revision: ac.Revision,
		CredentialRevision: ac.CredentialRevision,
		GatewayId:          optionalID(ac.GatewayID),
	}, nil
}
