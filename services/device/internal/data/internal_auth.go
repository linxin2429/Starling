package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 认证上下文与设备身份的点查询（设计第 6.7、6.12、8.6 节）：在内部池的租户只读事务内按 uk_device_tenant_id_product_id_name
// 读取一台未删除的设备；产品状态行有墓碑时视为不存在（产品已删除，其下设备正在清理）。

// sqlLiveDeviceByName 是按 (租户, 产品, deviceName) 读取未删除、产品无墓碑的设备的 FROM 与 WHERE 子句（设备表别名 d）。
const sqlLiveDeviceByName = ` FROM device d WHERE d.tenant_id = ? AND d.product_id = ? AND d.name = ?
AND d.deleted_at IS NULL AND NOT EXISTS (SELECT 1 FROM device_product_state s WHERE s.tenant_id = d.tenant_id
AND s.product_id = d.product_id AND s.tombstone_time IS NOT NULL)`

// AuthContextRepo 实现 biz.AuthContextRepo。
type AuthContextRepo struct{ d *Data }

var _ biz.AuthContextRepo = (*AuthContextRepo)(nil)

// NewAuthContextRepo 创建认证上下文仓储；d 为内部池的数据层（与 internalTx 绑定同一个池）。
func NewAuthContextRepo(d *Data) *AuthContextRepo { return &AuthContextRepo{d: d} }

// authRow 是认证上下文读取的一行。
type authRow struct {
	ID                 uuid.UUID  `gorm:"column:id"`
	GatewayID          *uuid.UUID `gorm:"column:gateway_id"`
	ProductID          uuid.UUID  `gorm:"column:product_id"`
	Enabled            bool       `gorm:"column:enabled"`
	Revision           int64      `gorm:"column:revision"`
	CredentialRevision int64      `gorm:"column:credential_revision"`
	SecretCipher       []byte     `gorm:"column:secret_cipher"`
	KeyVersion         *int32     `gorm:"column:key_version"`
}

// GetAuthRecord 实现 biz.AuthContextRepo。
func (r *AuthContextRepo) GetAuthRecord(ctx context.Context, tenantID, productID uuid.UUID, deviceName string,
) (biz.AuthRecord, bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return biz.AuthRecord{}, false, err
	}
	var rows []authRow
	err = tx.Raw(`SELECT d.id, d.product_id, d.enabled, d.revision, d.credential_revision, d.secret_cipher,
d.key_version, (SELECT gw.id FROM device gw WHERE gw.tenant_id=d.tenant_id AND gw.id=d.gateway_id
AND gw.deleted_at IS NULL) AS gateway_id`+sqlLiveDeviceByName, tenantID, productID, deviceName).Scan(&rows).Error
	if err != nil {
		return biz.AuthRecord{}, false, wrap("读取认证上下文", err)
	}
	if len(rows) == 0 {
		return biz.AuthRecord{}, false, nil
	}
	row := rows[0]
	if row.KeyVersion == nil || *row.KeyVersion < 1 || len(row.SecretCipher) == 0 {
		return biz.AuthRecord{}, false, fmt.Errorf("device: 设备 %s 的密文或密钥版本不合法", row.ID)
	}
	return biz.AuthRecord{
		DeviceID: row.ID, ProductID: row.ProductID, Enabled: row.Enabled, Revision: row.Revision,
		GatewayID:          derefUUID(row.GatewayID),
		CredentialRevision: row.CredentialRevision,
		Sealed:             biz.SealedSecret{Cipher: row.SecretCipher, KeyVersion: uint32(*row.KeyVersion)},
	}, true, nil
}
