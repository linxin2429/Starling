package biz

import (
	"context"

	"github.com/google/uuid"
)

// 本文件定义内部接口子领域（T5）的端口。

//go:generate mockgen -source=internal_ports.go -destination=mock/mock_internal.go -package=mock

// ProductRoute 是 productKey 路由表中的有效路由（ADR-0034）。
type ProductRoute struct {
	TenantID  uuid.UUID
	ProductID uuid.UUID
}

// RouteResolver 按 productKey 定位产品所属的租户与产品 ID。实现自行开启不要求租户的只读事务（路由表是平台级表，
// 读取不受租户限制），必须在业务事务之外调用。
type RouteResolver interface {
	// ResolveProductKey 返回 productKey 的有效路由；不存在或已写墓碑（产品已删除）返回 PRODUCT_NOT_FOUND。
	ResolveProductKey(ctx context.Context, productKey string) (ProductRoute, error)
}

// InternalMetrics 是内部接口用例的业务指标（data.Metrics 实现）。
type InternalMetrics interface {
	// SignatureVerified 记录一次动态注册签名校验的结果（SignatureResult* 常量）。
	SignatureVerified(result string)
}
