package data

import (
	"time"

	"github.com/google/uuid"
)

// 租户用量的模型（T2；表结构见迁移 20261206010500_create_tenant_usage.sql）。

// usageColumns 是 product_tenant_usage 的全部列。
var usageColumns = []string{
	"id", "tenant_id", "product_count", "product_count_v2", "tsl_bytes", "created_at", "updated_at",
	"created_by", "updated_by",
}

// usageModel 对应 product_tenant_usage（每租户一行）。
type usageModel struct {
	ID             uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID       uuid.UUID `gorm:"column:tenant_id"`
	ProductCount   int32     `gorm:"column:product_count"`
	ProductCountV2 *int64    `gorm:"column:product_count_v2"`
	TSLBytes       int64     `gorm:"column:tsl_bytes"`
	CreatedAt      time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt      time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy      string    `gorm:"column:created_by"`
	UpdatedBy      string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (usageModel) TableName() string { return "product_tenant_usage" }
