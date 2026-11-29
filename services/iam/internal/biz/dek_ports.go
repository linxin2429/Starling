package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 本文件定义 iam dek rewrap 的端口（设计文档第 6.6、8.3 节，L-25）：孤儿 DEK 的列出与删除、重新包装与 KEK 版本读取。

// OrphanDEKStore 列出并删除孤儿 DEK（建租户主事务失败后留下的、租户行不存在的 DEK）。方法各自开启短事务，
// 不得在 Transactor 的事务内调用。
type OrphanDEKStore interface {
	// ListOrphanDEKTenants 列出持有孤儿 DEK 的租户 ID：tenant 表中不存在该租户，且 DEK 创建早于 before（不限 KEK 版本）；
	// 按租户 ID 升序返回大于 after 的至多 limit 个。平台任务（平台连接池 + AsPlatform，只读）。
	ListOrphanDEKTenants(ctx context.Context, before time.Time, after uuid.UUID, limit int) ([]uuid.UUID, error)
	// DeleteOrphanDEKs 在租户 tenantID 的短事务中删除该租户创建早于 before 的 DEK（租户行存在时不删除），返回删除数。
	DeleteOrphanDEKs(ctx context.Context, tenantID uuid.UUID, before time.Time) (int, error)
}

// RewrapFunc 把 KEK 版本落后的全部 DEK 重新包装为当前 KEK 版本，每批最多 batch 条，返回已重新包装的数量（出错时为出错前的数量）。
type RewrapFunc func(ctx context.Context, batch int) (int, error)

// KEKVersionFunc 返回 KMS 当前的 KEK 版本。
type KEKVersionFunc func(ctx context.Context) (uint32, error)

// DEKMaintenanceMetrics 记录 DEK 维护（iot_iam_orphan_deks_deleted_total）。DEK 维护只在一次性的 iam dek rewrap
// 进程中执行，该进程不暴露 /metrics，计数随进程退出丢失、Prometheus 采集不到；删除数以标准输出与审计
// new_value.orphans_deleted 为准。
type DEKMaintenanceMetrics interface {
	// OrphanDEKsDeleted 记录删除的孤儿 DEK 数。
	OrphanDEKsDeleted(n int)
}
