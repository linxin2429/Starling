package data

import (
	"time"

	"github.com/google/uuid"
)

// 产品状态行的模型（表结构见迁移 20261207010300_create_device_product_state.sql）。

// productStateColumns 是 device_product_state 的全部列。
var productStateColumns = []string{
	"id", "tenant_id", "product_id", "product_key", "tombstone_time", "product_delete_time", "created_at",
	"updated_at", "created_by", "updated_by",
}

// productStateModel 对应 device_product_state（每个产品一行，墓碑不可撤销）。
type productStateModel struct {
	ID                uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID          uuid.UUID  `gorm:"column:tenant_id"`
	ProductID         uuid.UUID  `gorm:"column:product_id"`
	ProductKey        string     `gorm:"column:product_key"`
	TombstoneTime     *time.Time `gorm:"column:tombstone_time"`
	ProductDeleteTime *time.Time `gorm:"column:product_delete_time"`
	CreatedAt         time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt         time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy         string     `gorm:"column:created_by"`
	UpdatedBy         string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (productStateModel) TableName() string { return "device_product_state" }
