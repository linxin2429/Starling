package data

import (
	"context"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// RouteReader 实现 biz.RouteResolver：按 productKey 读取平台级路由表（ADR-0034）。路由表的读取策略不受租户限制，
// 因此在不要求租户的只读事务（db.TenantOptional）中查询；只读主库（内部接口，设计第 9.2 节）。
type RouteReader struct{ d *Data }

var _ biz.RouteResolver = (*RouteReader)(nil)

// NewRouteReader 创建路由表读取端。
func NewRouteReader(d *Data) *RouteReader { return &RouteReader{d: d} }

// ResolveProductKey 实现 biz.RouteResolver。
func (r *RouteReader) ResolveProductKey(ctx context.Context, productKey string) (biz.ProductRoute, error) {
	var rows []routeModel
	err := r.d.db.InTx(ctx, func(ctx context.Context) error {
		return r.d.conn(ctx).Select("owner_tenant_id", "product_id", "deleted_at").
			Where("product_key = ?", productKey).Limit(1).Find(&rows).Error
	}, db.TenantOptional(), db.ReadOnly())
	if err != nil {
		return biz.ProductRoute{}, wrap("读取 productKey 路由", err)
	}
	if len(rows) == 0 || rows[0].DeletedAt != nil {
		return biz.ProductRoute{}, biz.ErrProductNotFound.WithMetadata("product_key", productKey)
	}
	return biz.ProductRoute{TenantID: rows[0].OwnerTenantID, ProductID: rows[0].ProductID}, nil
}
