package data

import (
	"time"

	"github.com/google/uuid"
)

// Topic 类的模型（T2 创建：复制产品时复制 Topic 类；T4 使用；表结构见迁移 20261206010400_create_topic_class.sql）。

// topicClassColumns 是 product_topic_class 的全部列。
var topicClassColumns = []string{
	"id", "tenant_id", "product_id", "path", "access", "description", "is_script_enabled", "revision",
	"created_at", "updated_at",
	"created_by", "updated_by",
}

// topicClassModel 对应 product_topic_class。
type topicClassModel struct {
	ID              uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID        uuid.UUID `gorm:"column:tenant_id"`
	ProductID       uuid.UUID `gorm:"column:product_id"`
	Path            string    `gorm:"column:path"`
	Access          string    `gorm:"column:access"`
	IsScriptEnabled bool      `gorm:"column:is_script_enabled"`
	Description     string    `gorm:"column:description"`
	Revision        int64     `gorm:"column:revision"`
	CreatedAt       time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt       time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy       string    `gorm:"column:created_by"`
	UpdatedBy       string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (topicClassModel) TableName() string { return "product_topic_class" }
