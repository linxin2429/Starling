package data

import (
	"time"

	"github.com/google/uuid"
)

// 导入暂存行的模型（表结构见迁移 20261207010700_create_device_import_row.sql）。tags 是 jsonb，以 string 读写。

// importRowColumns 是读取导入行的列，不含扩展阶段只写的 row_number_v2。
var importRowColumns = []string{
	"id", "tenant_id", "task_id", "row_number", "device_name", "display_name", "tags", "longitude", "latitude",
	"altitude", "coordinate_system", "status", "reason", "detail", "device_id", "created_at", "updated_at",
	"created_by", "updated_by",
}

// importRowModel 对应 device_import_row。
type importRowModel struct {
	ID               uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID         uuid.UUID  `gorm:"column:tenant_id"`
	TaskID           uuid.UUID  `gorm:"column:task_id"`
	RowNumber        int32      `gorm:"column:row_number"`
	RowNumberV2      *int64     `gorm:"column:row_number_v2"`
	DeviceName       string     `gorm:"column:device_name"`
	DisplayName      string     `gorm:"column:display_name"`
	Tags             string     `gorm:"column:tags"`
	Longitude        *float64   `gorm:"column:longitude"`
	Latitude         *float64   `gorm:"column:latitude"`
	Altitude         *float64   `gorm:"column:altitude"`
	CoordinateSystem *string    `gorm:"column:coordinate_system"`
	Status           string     `gorm:"column:status"`
	Reason           *string    `gorm:"column:reason"`
	Detail           *string    `gorm:"column:detail"`
	DeviceID         *uuid.UUID `gorm:"column:device_id"`
	CreatedAt        time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt        time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy        string     `gorm:"column:created_by"`
	UpdatedBy        string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (importRowModel) TableName() string { return "device_import_row" }
