package data

import (
	"time"

	"github.com/google/uuid"
)

// scriptDraftColumns 是 product_script_draft 的全部列。
var scriptDraftColumns = []string{
	"id", "tenant_id", "product_id", "source", "source_sha256", "base_version", "revision", "created_at",
	"updated_at", "created_by", "updated_by",
}

// scriptDraftModel 对应 product_script_draft（首次保存时才插入）。
type scriptDraftModel struct {
	ID           uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID     uuid.UUID `gorm:"column:tenant_id"`
	ProductID    uuid.UUID `gorm:"column:product_id"`
	Source       string    `gorm:"column:source"`
	SourceSHA256 string    `gorm:"column:source_sha256"`
	BaseVersion  int64     `gorm:"column:base_version"`
	Revision     int64     `gorm:"column:revision"`
	CreatedAt    time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt    time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy    string    `gorm:"column:created_by"`
	UpdatedBy    string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (scriptDraftModel) TableName() string { return "product_script_draft" }

// scriptVersionColumns 是 product_script_version 的读取列。
var scriptVersionColumns = []string{
	"id", "tenant_id", "product_id", "version", "source", "source_sha256", "description",
	"has_raw_to_protocol", "has_protocol_to_raw", "has_transform_payload",
	"created_at", "updated_at", "created_by", "updated_by",
}

// scriptVersionModel 对应 product_script_version（只插入）。
type scriptVersionModel struct {
	ID                  uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID            uuid.UUID `gorm:"column:tenant_id"`
	ProductID           uuid.UUID `gorm:"column:product_id"`
	Version             int64     `gorm:"column:version"`
	Source              string    `gorm:"column:source"`
	SourceSHA256        string    `gorm:"column:source_sha256"`
	Description         string    `gorm:"column:description"`
	HasRawToProtocol    bool      `gorm:"column:has_raw_to_protocol"`
	HasProtocolToRaw    bool      `gorm:"column:has_protocol_to_raw"`
	HasTransformPayload bool      `gorm:"column:has_transform_payload"`
	CreatedAt           time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt           time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy           string    `gorm:"column:created_by"`
	UpdatedBy           string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (scriptVersionModel) TableName() string { return "product_script_version" }
