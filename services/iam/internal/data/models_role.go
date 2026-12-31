package data

import (
	"time"

	"github.com/google/uuid"
)

// 角色表 role 的模型 roleModel 与 role_permission 的模型 rolePermissionModel 已在 models.go（T1）中定义，
// 本文件补充 T2 使用的 role_department 与 role_binding（表结构见迁移 20261111010300_create_role.sql）。

// roleDepartmentModel 对应 role_department（自定义数据范围的部门）。
type roleDepartmentModel struct {
	ID           uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID     uuid.UUID `gorm:"column:tenant_id"`
	RoleID       uuid.UUID `gorm:"column:role_id"`
	DepartmentID uuid.UUID `gorm:"column:department_id"`
	CreatedAt    time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt    time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy    string    `gorm:"column:created_by"`
	UpdatedBy    string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (roleDepartmentModel) TableName() string { return "role_department" }

// roleBindingModel 对应 role_binding（用户或应用 ↔ 角色）。
type roleBindingModel struct {
	ID               uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID         uuid.UUID  `gorm:"column:tenant_id"`
	SubjectType      string     `gorm:"column:subject_type"`
	SubjectID        uuid.UUID  `gorm:"column:subject_id"`
	RoleID           uuid.UUID  `gorm:"column:role_id"`
	SourceProviderID *uuid.UUID `gorm:"column:source_provider_id"`
	CreatedAt        time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt        time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy        string     `gorm:"column:created_by"`
	UpdatedBy        string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (roleBindingModel) TableName() string { return "role_binding" }
