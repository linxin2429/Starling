package biz

import (
	"context"

	"github.com/google/uuid"
)

// 本文件定义内部接口 CountProductDevices（T2，P-N-1 的 device 部分）的端口。

//go:generate mockgen -source=internal_count_ports.go -destination=mock/mock_internal_count.go -package=mock

// ProductDeviceCounter 统计产品下未删除的设备数（内部池，uk_device_tenant_id_product_id_name 仅索引扫描）。
// 在 Transactor 的事务内工作。
type ProductDeviceCounter interface {
	CountProductDevices(ctx context.Context, tenantID, productID uuid.UUID) (int64, error)
}
