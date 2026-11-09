package data

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm/clause"
)

// 本文件是 iam 表的 GORM 模型（持久化表示，ADR-0029 落地约定第 3 条）：字段显式声明列名；
// created_at / updated_at 关闭 GORM 的自动时间，由注入的时钟显式写入；表结构以迁移为准，
// 模型只声明数据层用到的列（含 text[]、inet 等 database/sql 不能直接扫描的列的表使用部分投影）。

// tenantModel 对应 tenant（平台级表，无 RLS）。
type tenantModel struct {
	ID                uuid.UUID  `gorm:"column:id;primaryKey"`
	Code              string     `gorm:"column:code"`
	DisplayName       string     `gorm:"column:display_name"`
	State             string     `gorm:"column:state"`
	PlanCode          string     `gorm:"column:plan_code"`
	StorageTier       string     `gorm:"column:storage_tier"`
	FeatureOverrides  []byte     `gorm:"column:feature_overrides"`
	IsPlatform        bool       `gorm:"column:is_platform"`
	DisabledAt        *time.Time `gorm:"column:disabled_at"`
	SessionsNotBefore *time.Time `gorm:"column:sessions_not_before"`
	Revision          int64      `gorm:"column:revision"`
	CreatedAt         time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt         time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy         string     `gorm:"column:created_by"`
	UpdatedBy         string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (tenantModel) TableName() string { return "tenant" }

// tenantSettingModel 对应 tenant_setting。
type tenantSettingModel struct {
	ID             uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID       uuid.UUID `gorm:"column:tenant_id"`
	PermVersion    int64     `gorm:"column:perm_version"`
	OrgTreeVersion int64     `gorm:"column:org_tree_version"`
	CatalogVersion int32     `gorm:"column:catalog_version"`
	SecurityPolicy []byte    `gorm:"column:security_policy"`
	Revision       int64     `gorm:"column:revision"`
	CreatedAt      time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt      time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy      string    `gorm:"column:created_by"`
	UpdatedBy      string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (tenantSettingModel) TableName() string { return "tenant_setting" }

// versionColumns 是 tenant_setting 的三类版本列（读取与 RETURNING 共用）。
var versionColumns = []string{"tenant_id", "perm_version", "org_tree_version", "catalog_version"}

// tenantDataKeyModel 对应 tenant_data_key。
type tenantDataKeyModel struct {
	ID         uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID   uuid.UUID `gorm:"column:tenant_id"`
	Version    int32     `gorm:"column:version"`
	Wrapped    []byte    `gorm:"column:wrapped"`
	KEKVersion int32     `gorm:"column:kek_version"`
	CreatedAt  time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt  time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy  string    `gorm:"column:created_by"`
	UpdatedBy  string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (tenantDataKeyModel) TableName() string { return "tenant_data_key" }

// roleModel 对应 role。
type roleModel struct {
	ID           uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID     uuid.UUID `gorm:"column:tenant_id"`
	Code         string    `gorm:"column:code"`
	DisplayName  string    `gorm:"column:display_name"`
	Description  string    `gorm:"column:description"`
	TemplateCode *string   `gorm:"column:template_code"`
	DataScope    string    `gorm:"column:data_scope"`
	Revision     int64     `gorm:"column:revision"`
	CreatedAt    time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt    time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy    string    `gorm:"column:created_by"`
	UpdatedBy    string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (roleModel) TableName() string { return "role" }

// rolePermissionModel 对应 role_permission。
type rolePermissionModel struct {
	ID         uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID   uuid.UUID `gorm:"column:tenant_id"`
	RoleID     uuid.UUID `gorm:"column:role_id"`
	Permission string    `gorm:"column:permission"`
	CreatedAt  time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt  time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy  string    `gorm:"column:created_by"`
	UpdatedBy  string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (rolePermissionModel) TableName() string { return "role_permission" }

// sessionRef 是 session 的部分投影（吊销只需要会话 ID）。
type sessionRef struct {
	ID uuid.UUID `gorm:"column:id;primaryKey"`
}

// TableName 实现 GORM 的 Tabler。
func (sessionRef) TableName() string { return "session" }

// appRef 是 app 的部分投影（负责人联动只需要 ID 与显示名）。
type appRef struct {
	ID          uuid.UUID `gorm:"column:id;primaryKey"`
	DisplayName string    `gorm:"column:display_name"`
}

// TableName 实现 GORM 的 Tabler。
func (appRef) TableName() string { return "app" }

// accessKeyRef 是 app_access_key 的部分投影。
type accessKeyRef struct {
	AppID       uuid.UUID `gorm:"column:app_id"`
	AccessKeyID string    `gorm:"column:access_key_id"`
}

// TableName 实现 GORM 的 Tabler。
func (accessKeyRef) TableName() string { return "app_access_key" }

// userAuthzRef 是 iam_user 的部分投影（授权版本递增）。
type userAuthzRef struct {
	ID           uuid.UUID `gorm:"column:id;primaryKey"`
	AuthzVersion int64     `gorm:"column:authz_version"`
}

// TableName 实现 GORM 的 Tabler。
func (userAuthzRef) TableName() string { return "iam_user" }

// returning 构造显式列出列名的 RETURNING 子句（禁止 RETURNING *，PG-38）。
func returning(columns ...string) clause.Returning {
	cols := make([]clause.Column, len(columns))
	for i, c := range columns {
		cols[i] = clause.Column{Name: c}
	}
	return clause.Returning{Columns: cols}
}
