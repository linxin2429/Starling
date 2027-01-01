package service

import (
	"context"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// InternalService 实现 iot.device.v1.InternalService（设计第 6.5、6.7、6.11、6.12、9.2 节）：只接受服务主体，调用方白名单由
// grpcx 的鉴权器按 internal.callers 判定并计数（D18）。租户来自请求参数（服务令牌不带租户），不来自调用主体。
// CountProductDevices 在本文件；认证上下文、设备集合与设备身份分别在 internal_auth.go、internal_targets.go、
// internal_identity.go。
type InternalService struct {
	devicev1.UnimplementedInternalServiceServer

	count    *biz.InternalCountUsecase
	auth     *biz.InternalAuthUsecase
	targets  *biz.InternalTargetsUsecase
	identity *biz.InternalIdentityUsecase
	// targetCodec 为设备集合解析的分页令牌（与管理列表同一签名密钥，页大小 1000 / 1000，第 6.11 节）。
	targetCodec  *pagination.Codec
	rules        RuleDeps
	registration *biz.RegistrationUsecase
}

// NewInternalService 创建内部接口服务。
func NewInternalService(count *biz.InternalCountUsecase, auth *biz.InternalAuthUsecase,
	targets *biz.InternalTargetsUsecase, identity *biz.InternalIdentityUsecase,
	targetCodec *pagination.Codec, rules RuleDeps, registration *biz.RegistrationUsecase,
) *InternalService {
	return &InternalService{
		count: count, auth: auth, targets: targets, identity: identity,
		targetCodec: targetCodec, rules: rules, registration: registration,
	}
}

// CountProductDevices 实现 InternalService：产品下未删除的设备数，产品不存在或已删除时为 0（P-N-1）。
func (s *InternalService) CountProductDevices(ctx context.Context, req *devicev1.CountProductDevicesRequest,
) (*devicev1.CountProductDevicesResponse, error) {
	tenantID, err := uuid.Parse(req.GetTenantId())
	if err != nil {
		return nil, biz.InvalidField("tenant_id", "须为 UUID")
	}
	productID, err := uuid.Parse(req.GetProductId())
	if err != nil {
		return nil, biz.InvalidField("product_id", "须为 UUID")
	}
	n, err := s.count.CountProductDevices(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	return &devicev1.CountProductDevicesResponse{DeviceCount: n}, nil
}
