package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ProductStateRepo 实现 biz.ProductStateRepo：产品状态行（墓碑，设计 D6、第 6.5、7.3 节）。建设备的事务先
// INSERT … ON CONFLICT DO NOTHING 再 FOR SHARE 读取：多个建设备事务互不阻塞，只与 device-dom-product 写墓碑的
// FOR UPDATE 串行化。两侧都先经 queueProduct 排队。墓碑的写入由 T3 在本类型上追加。
type ProductStateRepo struct{ d *Data }

var _ biz.ProductStateRepo = (*ProductStateRepo)(nil)

// NewProductStateRepo 创建产品状态行仓储。
func NewProductStateRepo(d *Data) *ProductStateRepo { return &ProductStateRepo{d: d} }

// queueProduct 在访问产品状态行之前取该产品的事务级排队锁：建设备取共享锁，写墓碑取独占锁。行锁不排队，持续重叠的
// FOR SHARE 会让 FOR UPDATE 一直等不到；advisory lock 按到达顺序授予，写墓碑开始等待后，新的建设备事务排在它之后。
func queueProduct(tx *gorm.DB, lock string, tenantID, productID uuid.UUID) error {
	key := "product:" + tenantID.String() + ":" + productID.String()
	return wrap("排队等待产品状态行", tx.Exec("SELECT "+lock+"(hashtextextended(?,0))", key).Error)
}

// ShareProduct 实现 biz.ProductStateRepo。
func (r *ProductStateRepo) ShareProduct(ctx context.Context, tenantID, productID uuid.UUID, productKey string,
) (bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return false, err
	}
	if err := queueProduct(tx, "pg_advisory_xact_lock_shared", tenantID, productID); err != nil {
		return false, err
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	err = tx.Exec(`INSERT INTO device_product_state (id, tenant_id, product_id, product_key, created_at, updated_at,
created_by, updated_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		r.d.ids.New(), tenantID, productID, productKey, now, now, by, by).Error
	if err != nil {
		return false, wrap("写入产品状态行", err)
	}
	var tombstones []struct{ TombstoneTime *time.Time }
	err = tx.Raw(`SELECT tombstone_time FROM device_product_state WHERE tenant_id = ? AND product_id = ? FOR SHARE`,
		tenantID, productID).Scan(&tombstones).Error
	if err != nil {
		return false, wrap("读取产品状态行", err)
	}
	if len(tombstones) != 1 {
		// productKey 已被同租户的另一产品占用（product 保证 productKey 不复用，出现即数据不一致）
		return false, errorx.Internal(errorx.ReasonInternal, "产品状态行的 productKey 与产品不一致").
			WithMetadata("product", "products/"+productID.String())
	}
	return tombstones[0].TombstoneTime != nil, nil
}
