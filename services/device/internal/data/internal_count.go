package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ProductDeviceCounter 实现 biz.ProductDeviceCounter：产品下未删除的设备数（uk_device_tenant_id_product_id_name 的部分唯一
// 索引只含未删除的设备，计数为仅索引扫描，第 8.6 节）。
type ProductDeviceCounter struct{ d *Data }

var _ biz.ProductDeviceCounter = (*ProductDeviceCounter)(nil)

// NewProductDeviceCounter 创建计数仓储；d 为内部池的数据层（与 internalTx 绑定同一个池）。
func NewProductDeviceCounter(d *Data) *ProductDeviceCounter { return &ProductDeviceCounter{d: d} }

// CountProductDevices 实现 biz.ProductDeviceCounter。
func (r *ProductDeviceCounter) CountProductDevices(ctx context.Context, tenantID, productID uuid.UUID,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.Raw(`SELECT count(*) FROM device WHERE tenant_id = ? AND product_id = ? AND deleted_at IS NULL`,
		tenantID, productID).Scan(&n).Error
	if err != nil {
		return 0, wrap("统计产品的设备数", err)
	}
	return n, nil
}
