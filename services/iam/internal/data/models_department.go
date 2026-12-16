package data

import (
	"time"

	"github.com/google/uuid"
)

// departmentModel 对应 department（T2；表结构见迁移 20261111010200_create_org.sql）。
type departmentModel struct {
	ID           uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID     uuid.UUID  `gorm:"column:tenant_id"`
	ParentID     *uuid.UUID `gorm:"column:parent_id"`
	Kind         string     `gorm:"column:kind"`
	DisplayName  string     `gorm:"column:display_name"`
	SortOrder    int32      `gorm:"column:sort_order"`
	SortOrderV2  *int64     `gorm:"column:sort_order_v2"`
	LeaderUserID *uuid.UUID `gorm:"column:leader_user_id"`
	Path         string     `gorm:"column:path"`
	Depth        int16      `gorm:"column:depth"`
	Revision     int64      `gorm:"column:revision"`
	CreatedAt    time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt    time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy    string     `gorm:"column:created_by"`
	UpdatedBy    string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (departmentModel) TableName() string { return "department" }
