package data

import (
	"time"

	"github.com/google/uuid"
)

// 租户用量的模型（表结构见迁移 20261207010500_create_device_tenant_usage.sql）。

// usageColumns 是 device_tenant_usage 的全部列。
var usageColumns = []string{
	"id", "tenant_id", "device_count", "group_count", "active_task_count", "upload_day", "upload_count", "export_day",
	"export_count", "created_at", "updated_at", "created_by", "updated_by",
	"device_count_v2", "group_count_v2", "active_task_count_v2", "upload_count_v2", "export_count_v2",
}

// usageModel 对应 device_tenant_usage（每租户一行）。upload_day / export_day 是 date，以当日 UTC 零点的时间读写。
type usageModel struct {
	ID                uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID          uuid.UUID  `gorm:"column:tenant_id"`
	DeviceCount       int32      `gorm:"column:device_count"`
	GroupCount        int32      `gorm:"column:group_count"`
	ActiveTaskCount   int32      `gorm:"column:active_task_count"`
	UploadDay         *time.Time `gorm:"column:upload_day"`
	UploadCount       int32      `gorm:"column:upload_count"`
	ExportDay         *time.Time `gorm:"column:export_day"`
	ExportCount       int32      `gorm:"column:export_count"`
	DeviceCountV2     *int64     `gorm:"column:device_count_v2"`
	GroupCountV2      *int64     `gorm:"column:group_count_v2"`
	ActiveTaskCountV2 *int64     `gorm:"column:active_task_count_v2"`
	UploadCountV2     *int64     `gorm:"column:upload_count_v2"`
	ExportCountV2     *int64     `gorm:"column:export_count_v2"`
	CreatedAt         time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt         time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy         string     `gorm:"column:created_by"`
	UpdatedBy         string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (usageModel) TableName() string { return "device_tenant_usage" }
