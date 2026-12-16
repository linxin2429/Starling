package data

import (
	"time"

	"github.com/google/uuid"
)

// 设备分组与静态分组成员的模型（表结构见迁移 20261207010400_create_device_group.sql）。

// groupColumns 是 device_group 读取与 RETURNING 的列（不含 deleted_at 与扩展阶段只写的 member_count_v2）。
var groupColumns = []string{
	"id", "tenant_id", "display_name", "description", "type", "filter", "member_count", "revision", "created_at",
	"updated_at", "created_by", "updated_by",
}

// groupModel 对应 device_group。
type groupModel struct {
	ID            uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID      uuid.UUID  `gorm:"column:tenant_id"`
	DisplayName   string     `gorm:"column:display_name"`
	Description   string     `gorm:"column:description"`
	Type          string     `gorm:"column:type"`
	Filter        *string    `gorm:"column:filter"`
	MemberCount   int32      `gorm:"column:member_count"`
	MemberCountV2 *int64     `gorm:"column:member_count_v2"`
	Revision      int64      `gorm:"column:revision"`
	DeletedAt     *time.Time `gorm:"column:deleted_at"`
	CreatedAt     time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy     string     `gorm:"column:created_by"`
	UpdatedBy     string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (groupModel) TableName() string { return "device_group" }

// groupMemberColumns 是 device_group_member 的全部列。
var groupMemberColumns = []string{
	"id", "tenant_id", "group_id", "device_id", "created_at", "updated_at", "created_by", "updated_by",
}

// groupMemberModel 对应 device_group_member。
type groupMemberModel struct {
	ID        uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID  uuid.UUID `gorm:"column:tenant_id"`
	GroupID   uuid.UUID `gorm:"column:group_id"`
	DeviceID  uuid.UUID `gorm:"column:device_id"`
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy string    `gorm:"column:created_by"`
	UpdatedBy string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (groupMemberModel) TableName() string { return "device_group_member" }
