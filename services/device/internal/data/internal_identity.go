package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// IdentityRepo 实现 biz.IdentityRepo：与认证上下文相同的点查询条件（sqlLiveDeviceByName），只读取身份与归属，不读密文。
type IdentityRepo struct{ d *Data }

var _ biz.IdentityRepo = (*IdentityRepo)(nil)

// NewIdentityRepo 创建设备身份仓储；d 为内部池的数据层（与 internalTx 绑定同一个池）。
func NewIdentityRepo(d *Data) *IdentityRepo { return &IdentityRepo{d: d} }

// identityRow 是设备身份读取的一行。
type identityRow struct {
	ID        uuid.UUID  `gorm:"column:id"`
	ProductID uuid.UUID  `gorm:"column:product_id"`
	Enabled   bool       `gorm:"column:enabled"`
	OrgID     *uuid.UUID `gorm:"column:org_id"`
	CreatedBy string     `gorm:"column:created_by"`
}

// GetIdentity 实现 biz.IdentityRepo。
func (r *IdentityRepo) GetIdentity(ctx context.Context, tenantID, productID uuid.UUID, deviceName string,
) (biz.IdentityRecord, bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return biz.IdentityRecord{}, false, err
	}
	var rows []identityRow
	err = tx.Raw(`SELECT d.id, d.product_id, d.enabled, d.org_id, d.created_by`+sqlLiveDeviceByName,
		tenantID, productID, deviceName).Scan(&rows).Error
	if err != nil {
		return biz.IdentityRecord{}, false, wrap("读取设备身份", err)
	}
	if len(rows) == 0 {
		return biz.IdentityRecord{}, false, nil
	}
	row := rows[0]
	owner := biz.Owner{TenantID: tenantID, CreatedBy: row.CreatedBy}
	if row.OrgID != nil {
		owner.OrgID = *row.OrgID
	}
	return biz.IdentityRecord{DeviceID: row.ID, ProductID: row.ProductID, Enabled: row.Enabled, Owner: owner}, true, nil
}
