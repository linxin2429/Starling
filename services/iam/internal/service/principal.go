package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// Caller 是经 grpcx 认证的调用方：主体与其租户（代租户时为目标租户，iam 只从主体取租户，不读 x-tenant-id）。
type Caller struct {
	Principal *principal.Principal
	TenantID  uuid.UUID
}

// CallerFrom 返回调用方；主体缺失或租户非法时返回错误。
func CallerFrom(ctx context.Context) (Caller, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return Caller{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	tid, err := uuid.Parse(p.TenantID)
	if err != nil {
		return Caller{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	return Caller{Principal: p, TenantID: tid}, nil
}

// IsPlatformAdmin 判断调用方是否为平台超级管理员（padm，含代租户）。
func (c Caller) IsPlatformAdmin() bool {
	return c.Principal.Type == principal.TypeUser && c.Principal.PlatformAdmin
}

// IsPlatformTenantUser 判断调用方是否为平台租户的用户（TenantService 等平台级接口的前置条件）。
// 代租户主体的 tid 为目标租户，只有 htid 为平台租户时才算平台人员。
func (c Caller) IsPlatformTenantUser() bool {
	return c.Principal.Type == principal.TypeUser && c.Principal.ActorTenantID() == biz.PlatformTenantID.String()
}

// ParseID 解析资源名中的 UUID；格式非法时按「不存在」处理（与 BOLA 的 NOT_FOUND 一致，不泄露格式信息）。
func ParseID(s string, notFound *errorx.Error) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, notFound
	}
	return id, nil
}
