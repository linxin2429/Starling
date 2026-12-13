package biz

import (
	"context"

	"github.com/google/uuid"
)

// 本文件定义内部接口 ResolveDeviceIdentity（T6，设计第 6.12 节）的端口。

//go:generate mockgen -source=internal_identity_ports.go -destination=mock/mock_internal_identity.go -package=mock

// IdentityRecord 是设备身份核对所需的设备记录（不含密文）。
type IdentityRecord struct {
	DeviceID  uuid.UUID
	ProductID uuid.UUID
	// Enabled 为管理状态。
	Enabled bool
	// Owner 为数据范围判定中的归属。
	Owner Owner
}

// IdentityRepo 读取设备身份（内部池，uk_device_tenant_id_product_id_name 点查询）。在 Transactor 的事务内工作。
type IdentityRepo interface {
	// GetIdentity 按 (租户, 产品 ID, deviceName) 读取未删除的设备；设备不存在、已删除或产品状态行有墓碑时 found 为 false。
	GetIdentity(ctx context.Context, tenantID, productID uuid.UUID, deviceName string,
	) (rec IdentityRecord, found bool, err error)
}
