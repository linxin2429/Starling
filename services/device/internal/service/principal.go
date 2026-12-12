package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Caller 是经 grpcx 认证的调用方：主体与其租户（代租户时为目标租户；租户只来自主体，第 14 节）。
type Caller struct {
	Principal *principal.Principal
	TenantID  uuid.UUID
}

// CallerFrom 返回对外方法的调用方；主体缺失或租户非法时返回错误。服务主体的令牌不带租户，不能调用对外方法。
func CallerFrom(ctx context.Context) (Caller, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return Caller{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	tid, err := uuid.Parse(p.TenantID)
	if err != nil || tid == uuid.Nil {
		return Caller{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	return Caller{Principal: p, TenantID: tid}, nil
}

// Delegated 判断调用方是否为平台管理员代租户操作的主体（HomeTenantID 非空）：查看密钥拒绝这类主体（D18）。
func (c Caller) Delegated() bool { return c.Principal.HomeTenantID != "" }
