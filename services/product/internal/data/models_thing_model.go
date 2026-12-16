package data

import (
	"time"

	"github.com/google/uuid"
)

// 物模型草稿、版本与发布台账的模型（T2 创建，T3 使用；表结构见迁移 20261206010300_create_thing_model.sql）。
// content 是 text 列：规范 TSL 字节原样存储（第 5.5 节），以 string 读写；ledger 是 jsonb（tsl.Ledger 的 JSON）。

// draftColumns 是 product_tsl_draft 的全部列。
var draftColumns = []string{
	"id", "tenant_id", "product_id", "content", "content_sha256", "base_version", "revision", "created_at",
	"updated_at", "created_by", "updated_by",
}

// draftModel 对应 product_tsl_draft（每产品一行）。
type draftModel struct {
	ID            uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID      uuid.UUID `gorm:"column:tenant_id"`
	ProductID     uuid.UUID `gorm:"column:product_id"`
	Content       string    `gorm:"column:content"`
	ContentSHA256 string    `gorm:"column:content_sha256"`
	BaseVersion   int64     `gorm:"column:base_version"`
	Revision      int64     `gorm:"column:revision"`
	CreatedAt     time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy     string    `gorm:"column:created_by"`
	UpdatedBy     string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (draftModel) TableName() string { return "product_tsl_draft" }

// versionColumns 是 product_tsl_version 的读取列。历史版本只写原列。
var versionColumns = []string{
	"id", "tenant_id", "product_id", "version", "content", "content_sha256", "description", "row_bytes",
	"column_count", "charged_bytes", "created_at", "updated_at", "created_by", "updated_by",
}

// versionInsertColumns 包含扩展阶段双写的预算列。
var versionInsertColumns = append([]string{"row_bytes_v2", "column_count_v2"}, versionColumns...)

// versionModel 对应 product_tsl_version（只插入）。
type versionModel struct {
	ID            uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID      uuid.UUID `gorm:"column:tenant_id"`
	ProductID     uuid.UUID `gorm:"column:product_id"`
	Version       int64     `gorm:"column:version"`
	Content       string    `gorm:"column:content"`
	ContentSHA256 string    `gorm:"column:content_sha256"`
	Description   string    `gorm:"column:description"`
	RowBytes      int32     `gorm:"column:row_bytes"`
	ColumnCount   int32     `gorm:"column:column_count"`
	RowBytesV2    *int64    `gorm:"column:row_bytes_v2"`
	ColumnCountV2 *int64    `gorm:"column:column_count_v2"`
	ChargedBytes  int64     `gorm:"column:charged_bytes"`
	CreatedAt     time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy     string    `gorm:"column:created_by"`
	UpdatedBy     string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (versionModel) TableName() string { return "product_tsl_version" }

// ledgerColumns 是 product_tsl_ledger 的插入列，读取只使用版本号与台账内容。
var ledgerColumns = []string{
	"id", "tenant_id", "product_id", "version", "ledger", "row_bytes", "column_count", "row_bytes_v2",
	"column_count_v2", "revision", "created_at", "updated_at", "created_by", "updated_by",
}

// ledgerModel 对应 product_tsl_ledger（每产品一行）。
type ledgerModel struct {
	ID            uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID      uuid.UUID `gorm:"column:tenant_id"`
	ProductID     uuid.UUID `gorm:"column:product_id"`
	Version       int64     `gorm:"column:version"`
	Ledger        string    `gorm:"column:ledger"`
	RowBytes      int32     `gorm:"column:row_bytes"`
	ColumnCount   int32     `gorm:"column:column_count"`
	RowBytesV2    *int64    `gorm:"column:row_bytes_v2"`
	ColumnCountV2 *int64    `gorm:"column:column_count_v2"`
	Revision      int64     `gorm:"column:revision"`
	CreatedAt     time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy     string    `gorm:"column:created_by"`
	UpdatedBy     string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (ledgerModel) TableName() string { return "product_tsl_ledger" }
