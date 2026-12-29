package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 本文件定义产品删除处理（device-dom-product，T3）的仓储与指标端口（设计第 6.5、7.3 节，P-N-2）。

//go:generate mockgen -source=product_deleted_ports.go -destination=mock/mock_product_deleted.go -package=mock

// DeletedProductVerifier 绕过缓存向 product 核实删除事件（第 6.5 节「核实」，data.ProductCatalog 实现）。不存在、已删除
// 或不属于给定租户时返回 ErrProductNotInCatalog；product 不可用等其他错误原样返回。
type DeletedProductVerifier interface {
	// VerifyProduct 按 (租户, 产品 ID) 核实产品是否仍存在。
	VerifyProduct(ctx context.Context, tenantID, productID uuid.UUID) (Product, error)
	// VerifyProductKey 按 productKey 核实它是否仍属于某个存活的产品（productKey 由 product 随机分配、全局唯一且不复用）。
	VerifyProductKey(ctx context.Context, productKey string) (Product, error)
}

// ProductTombstoneRepo 写入产品墓碑（data 在 T2 的产品状态行仓储上实现）。只在 Transactor 的事务内工作。
type ProductTombstoneRepo interface {
	// Tombstone 确保产品状态行存在（INSERT … ON CONFLICT DO NOTHING，新行直接带墓碑）并以 FOR UPDATE 锁定；墓碑为空时写入
	// tombstone_time = 当前时间、product_delete_time = deleteTime，已有墓碑保持不变。返回生效的产品删除时间（第一次处理时
	// 写入的值）。productKey 只在新建行时写入。
	Tombstone(ctx context.Context, tenantID, productID uuid.UUID, productKey string, deleteTime time.Time,
	) (time.Time, error)
}

// ProductDevicesRepo 读取墓碑产品下的设备（data 在 T2 的设备仓储上实现，业务池）。
type ProductDevicesRepo interface {
	// LockWindowDevices 以 FOR UPDATE 读取产品下 created_at 晚于 since 的未删除设备，按 id 升序最多 limit 台（含连接状态，
	// 第 6.1 节加锁顺序）。只在 Transactor 的事务内工作。
	LockWindowDevices(ctx context.Context, tenantID, productID uuid.UUID, since time.Time, limit int,
	) ([]*Device, error)
	// HasWindowDevices 在空批的同一事务中用新快照复核冻结窗口内是否还有未删除的设备。
	HasWindowDevices(ctx context.Context, tenantID, productID uuid.UUID, since time.Time) (bool, error)
	// LockDeviceGroups 对 deviceIDs（已 FOR UPDATE 的一批设备）所在的全部未删除分组按 id 升序 FOR UPDATE（第 6.1 节：
	// 整批一次排序，之后逐台软删除时再取同一分组的锁不再等待，批次之间不形成环）。只在 Transactor 的事务内工作。
	LockDeviceGroups(ctx context.Context, tenantID uuid.UUID, deviceIDs []uuid.UUID) error
	// CountRetainedDevices 统计产品下 created_at 不晚于 since 的未删除设备（保留设备）。
	CountRetainedDevices(ctx context.Context, tenantID, productID uuid.UUID, since time.Time) (int64, error)
}

// 产品删除事件的处理结果（iot_device_product_deletions_total 的 result）。
const (
	// ProductDeletionCleaned 表示已核实产品不存在、墓碑已写入、窗口内设备已删完。
	ProductDeletionCleaned = "cleaned"
	// ProductDeletionUnverified 表示产品仍存在（伪造或误投的删除事件），不写墓碑、转入 DLQ。
	ProductDeletionUnverified = "unverified"
	// ProductDeletionRetry 表示核实或清理暂时失败（product、PostgreSQL 不可用等），等待退避重投。
	ProductDeletionRetry = "retry"
)

// ProductDeletionResults 是全部处理结果（指标预置用）。
var ProductDeletionResults = []string{ProductDeletionCleaned, ProductDeletionUnverified, ProductDeletionRetry}

// ProductDeletedMetrics 是产品删除处理的业务指标（data.ProductDeletedMetrics 实现）。
type ProductDeletedMetrics interface {
	// ProductDeletion 记录一次处理结果（result 取 ProductDeletion*）。
	ProductDeletion(result string)
	// RetainedDevices 记录墓碑产品下保留的存量设备数（n > 0 时计数，重投时重复上报）。
	RetainedDevices(n int64)
}
