package data

import (
	"time"

	"github.com/google/uuid"
)

// loginLogModel 对应 login_log（按月分区、只追加；表结构见迁移 20261111010600_create_log.sql）。认证流程写入（T4），
// 登录日志查询（T6）复用同一模型。client_ip 以文本读写（inet 由 PostgreSQL 转换）。
type loginLogModel struct {
	ID                  uuid.UUID  `gorm:"column:id;primaryKey"`
	CreatedAt           time.Time  `gorm:"column:created_at;primaryKey;autoCreateTime:false"`
	TenantID            uuid.UUID  `gorm:"column:tenant_id"`
	UserID              *uuid.UUID `gorm:"column:user_id"`
	ProviderID          *uuid.UUID `gorm:"column:provider_id"`
	Username            string     `gorm:"column:username"`
	Event               string     `gorm:"column:event"`
	Result              string     `gorm:"column:result"`
	FailureReason       string     `gorm:"column:failure_reason"`
	ClientIP            *string    `gorm:"column:client_ip"`
	UserAgent           string     `gorm:"column:user_agent"`
	SessionID           *uuid.UUID `gorm:"column:session_id"`
	AttemptedTenantCode *string    `gorm:"column:attempted_tenant_code"`
	UpdatedAt           time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy           string     `gorm:"column:created_by"`
	UpdatedBy           string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (loginLogModel) TableName() string { return "login_log" }

// loginLogColumns 是 login_log 的全部列（写入与读取共用，禁止 SELECT *）。
var loginLogColumns = []string{
	"id", "created_at", "tenant_id", "user_id", "username", "event", "result", "failure_reason", "client_ip",
	"user_agent", "session_id", "attempted_tenant_code", "updated_at", "created_by", "updated_by", "provider_id",
}
