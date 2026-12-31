package data

import (
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
)

// 审计、登录与封口日志的分区表（PG-58～PG-60）。
const (
	TableAuditLog = "audit_log"
	TableLoginLog = "login_log"
	TableLogSeal  = "log_seal"
)

// PartitionSpecs 按月预建 3 个月，新分区与父表一样只追加、强制 RLS。封口与审计日志同保留期。
func PartitionSpecs(roles migrations.Roles, auditRetention, loginRetention time.Duration) []db.PartitionSpec {
	appendOnly := []db.PartitionGrant{
		{Revoke: true, Privileges: []string{"UPDATE", "DELETE", "TRUNCATE"}, Role: roles.App},
		{Revoke: true, Privileges: []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"}, Role: roles.Platform},
	}
	return []db.PartitionSpec{
		{Table: TableAuditLog, Retention: auditRetention, RLS: &db.RLSOptions{}, Grants: appendOnly},
		{Table: TableLoginLog, Retention: loginRetention, RLS: &db.RLSOptions{}, Grants: appendOnly},
		{Table: TableLogSeal, Retention: auditRetention, RLS: &db.RLSOptions{}, Grants: appendOnly},
	}
}
