package data

import (
	"context"
	"strconv"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// productKeyAttempts 是 productKey 冲突时的最多尝试次数（D1）。
const productKeyAttempts = 3

// RouteRepo 实现 biz.RouteRepo：productKey 路由表（平台级路由表，ADR-0034）。写入受 RLS 写入策略（owner_tenant_id 须
// 等于事务租户）与列级 GRANT（只能写墓碑）约束；路由行与产品行在同一租户事务内写入。
type RouteRepo struct {
	d       *Data
	metrics *Metrics
	newKey  func() string
}

var _ biz.RouteRepo = (*RouteRepo)(nil)

// RouteOption 定制 RouteRepo。
type RouteOption func(*RouteRepo)

// WithKeyGenerator 替换 productKey 生成器（测试注入固定键以模拟冲突）。
func WithKeyGenerator(gen func() string) RouteOption { return func(r *RouteRepo) { r.newKey = gen } }

// NewRouteRepo 创建路由表仓储；m 为业务指标（冲突计数，可为 nil）。
func NewRouteRepo(d *Data, m *Metrics, opts ...RouteOption) *RouteRepo {
	r := &RouteRepo{d: d, metrics: m, newKey: NewProductKey}
	for _, o := range opts {
		o(r)
	}
	return r
}

// insertRouteSQL 写入路由行；键已被占用时不报错（不产生会使事务中止的 23505），RETURNING 没有返回行。
const insertRouteSQL = `INSERT INTO product_key_route
    (id, product_key, owner_tenant_id, product_id, created_at, updated_at, created_by, updated_by)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (product_key) DO NOTHING
RETURNING id`

// AllocateKey 实现 biz.RouteRepo。
func (r *RouteRepo) AllocateKey(ctx context.Context, tenantID, productID uuid.UUID) (string, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return "", err
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	for range productKeyAttempts {
		key := r.newKey()
		var ids []uuid.UUID
		err := tx.Raw(insertRouteSQL, r.d.ids.New(), key, tenantID, productID, now, now, by, by).Scan(&ids).Error
		if err != nil {
			return "", wrap("写入 productKey 路由", err)
		}
		if len(ids) == 1 {
			return key, nil
		}
		r.metrics.KeyCollision()
	}
	return "", errorx.Internal(errorx.ReasonInternal, "productKey 连续冲突，无法分配").
		WithMetadata("attempts", strconv.Itoa(productKeyAttempts))
}

// TombstoneRoute 实现 biz.RouteRepo。
func (r *RouteRepo) TombstoneRoute(ctx context.Context, tenantID, productID uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	now := r.d.now()
	res := tx.Model(&routeModel{}).Where("owner_tenant_id = ? AND product_id = ? AND deleted_at IS NULL",
		tenantID, productID).Updates(map[string]any{
		"deleted_at": now, "updated_at": now, "updated_by": biz.CreatedBy(ctx),
	})
	if res.Error != nil {
		return wrap("写入 productKey 路由墓碑", res.Error)
	}
	if res.RowsAffected != 1 {
		return errorx.Internal(errorx.ReasonInternal, "产品的 productKey 路由不存在或已有墓碑").
			WithMetadata("product_id", productID.String())
	}
	return nil
}
