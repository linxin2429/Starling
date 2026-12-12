package data

import (
	"time"

	"github.com/google/uuid"
)

// 连接状态的模型（表结构见迁移 20261207010200_create_device_connectivity.sql）。

// connectivityColumns 是 device_connectivity 的全部列。
var connectivityColumns = []string{
	"id", "tenant_id", "device_id", "state", "epoch", "reason", "protocol", "change_time", "created_at", "updated_at",
	"created_by", "updated_by",
}

// connectivityModel 对应 device_connectivity（每设备一行）。
type connectivityModel struct {
	ID         uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID   uuid.UUID `gorm:"column:tenant_id"`
	DeviceID   uuid.UUID `gorm:"column:device_id"`
	State      string    `gorm:"column:state"`
	Epoch      int64     `gorm:"column:epoch"`
	Reason     string    `gorm:"column:reason"`
	Protocol   string    `gorm:"column:protocol"`
	ChangeTime time.Time `gorm:"column:change_time"`
	CreatedAt  time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt  time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy  string    `gorm:"column:created_by"`
	UpdatedBy  string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (connectivityModel) TableName() string { return "device_connectivity" }
