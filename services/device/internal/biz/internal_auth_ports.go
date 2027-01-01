package biz

import (
	"context"

	"github.com/google/uuid"
)

// 本文件定义内部接口 ResolveDeviceAuthContext（T6，设计第 6.7 节）的端口。

//go:generate mockgen -source=internal_auth_ports.go -destination=mock/mock_internal_auth.go -package=mock

// AuthRecord 是认证上下文所需的设备记录（含密文）。
type AuthRecord struct {
	DeviceID  uuid.UUID
	GatewayID uuid.UUID
	ProductID uuid.UUID
	// Enabled 为管理状态。
	Enabled bool
	// Revision 与 CredentialRevision 为设备 revision 与凭证版本。
	Revision           int64
	CredentialRevision int64
	// Sealed 为 deviceSecret 的密文。
	Sealed SealedSecret
}

// AuthContextRepo 读取认证上下文（内部池，uk_device_tenant_id_product_id_name 点查询）。在 Transactor 的事务内工作。
type AuthContextRepo interface {
	// GetAuthRecord 按 (租户, 产品 ID, deviceName) 读取未删除的设备与密文；设备不存在、已删除或产品状态行有墓碑时
	// found 为 false。
	GetAuthRecord(ctx context.Context, tenantID, productID uuid.UUID, deviceName string,
	) (rec AuthRecord, found bool, err error)
}

// AuthContextMetrics 是认证上下文的业务指标（data.InternalMetrics 实现）。
type AuthContextMetrics interface {
	// AuthContextLookup 记录一次查询的结果（iot_device_auth_context_lookups_total 的 found / not_found）。
	AuthContextLookup(found bool)
}
