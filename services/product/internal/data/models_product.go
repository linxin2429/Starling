package data

import (
	"time"

	"github.com/google/uuid"
)

// 产品与 productKey 路由表的模型（T2；表结构见迁移 20261206010200_create_product.sql）。
// access_config / runtime_config 是 jsonb，存 AccessConfig / RuntimeConfig 的 protojson（已填默认值），以 string 读写。

// productColumns 是 product 读取与 RETURNING 的列：不含 secret_cipher / key_version（只有密钥方法读写密文）与 deleted_at。
var productColumns = []string{
	"id", "tenant_id", "product_key", "display_name", "description", "category_id", "node_type", "data_format",
	"state", "access_config", "runtime_config", "thing_model_version", "script_version",
	"publish_time", "revision", "created_at",
	"updated_at", "created_by", "updated_by",
}

// productInsertColumns 是写入新产品的列。
var productInsertColumns = append([]string{"secret_cipher", "key_version"}, productColumns...)

// productModel 对应 product。
type productModel struct {
	ID                uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID          uuid.UUID  `gorm:"column:tenant_id"`
	ProductKey        string     `gorm:"column:product_key"`
	DisplayName       string     `gorm:"column:display_name"`
	Description       string     `gorm:"column:description"`
	CategoryID        *uuid.UUID `gorm:"column:category_id"`
	NodeType          string     `gorm:"column:node_type"`
	DataFormat        string     `gorm:"column:data_format"`
	State             string     `gorm:"column:state"`
	AccessConfig      string     `gorm:"column:access_config"`
	RuntimeConfig     string     `gorm:"column:runtime_config"`
	SecretCipher      []byte     `gorm:"column:secret_cipher"`
	KeyVersion        int32      `gorm:"column:key_version"`
	ScriptVersion     int64      `gorm:"column:script_version"`
	ThingModelVersion int64      `gorm:"column:thing_model_version"`
	PublishTime       *time.Time `gorm:"column:publish_time"`
	Revision          int64      `gorm:"column:revision"`
	DeletedAt         *time.Time `gorm:"column:deleted_at"`
	CreatedAt         time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt         time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy         string     `gorm:"column:created_by"`
	UpdatedBy         string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (productModel) TableName() string { return "product" }

// routeColumns 是 product_key_route 的全部列。
var routeColumns = []string{
	"id", "product_key", "owner_tenant_id", "product_id", "deleted_at", "created_at", "updated_at", "created_by",
	"updated_by",
}

// routeModel 对应 product_key_route（平台级路由表，ADR-0034）。
type routeModel struct {
	ID            uuid.UUID  `gorm:"column:id;primaryKey"`
	ProductKey    string     `gorm:"column:product_key"`
	OwnerTenantID uuid.UUID  `gorm:"column:owner_tenant_id"`
	ProductID     uuid.UUID  `gorm:"column:product_id"`
	DeletedAt     *time.Time `gorm:"column:deleted_at"`
	CreatedAt     time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy     string     `gorm:"column:created_by"`
	UpdatedBy     string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (routeModel) TableName() string { return "product_key_route" }
