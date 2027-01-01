package service

import (
	"context"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// AuthorizeDeviceRegistration 的签名格式和通道由 gRPC 契约拦截器校验，两个通道共用限速与 nonce。
func (s *InternalService) AuthorizeDeviceRegistration(ctx context.Context,
	req *devicev1.AuthorizeDeviceRegistrationRequest,
) (*devicev1.AuthorizeDeviceRegistrationResponse, error) {
	id, err := s.registration.Authorize(ctx, req.GetSourceIp(), biz.RegistrationProof{
		ProductKey: req.GetProductKey(), DeviceName: req.GetDeviceName(), ExpireTime: req.GetExpireTime(),
		Nonce: req.GetNonce(), Signature: req.GetSignature(),
	})
	if err != nil {
		return nil, err
	}
	return &devicev1.AuthorizeDeviceRegistrationResponse{
		TenantId: id.TenantID.String(), ProductId: id.ProductID.String(),
	}, nil
}
