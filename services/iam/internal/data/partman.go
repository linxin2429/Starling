package data

import (
	"time"

	"github.com/dengxinlin/iot-platform/pkg/db"
)

// 审计与登录日志的分区表（PG-58～PG-60，设计第 8.2 节「分区与保留」）。
const (
	TableAuditLog = "audit_log"
	TableLoginLog = "login_log"
)

// PartitionSpecs 返回 iam 的分区表配置：按月分区、预建 3 个月、新分区启用 RLS 并撤销应用账号的
// UPDATE / DELETE / TRUNCATE（只追加，N-3）；保留期由配置给出（下限 180 天由 conf 校验）。
func PartitionSpecs(appRole string, auditRetention, loginRetention time.Duration) []db.PartitionSpec {
	appendOnly := []db.PartitionGrant{
		{Revoke: true, Privileges: []string{"UPDATE", "DELETE", "TRUNCATE"}, Role: appRole},
	}
	return []db.PartitionSpec{
		{Table: TableAuditLog, Retention: auditRetention, RLS: &db.RLSOptions{}, Grants: appendOnly},
		{Table: TableLoginLog, Retention: loginRetention, RLS: &db.RLSOptions{}, Grants: appendOnly},
	}
}
