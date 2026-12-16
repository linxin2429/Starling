package data

import (
	"time"

	"github.com/google/uuid"
)

// 品类的模型（T2；表结构见迁移 20261206010100_create_category.sql）。thing_model 是 text 列：规范 TSL 字节原样存储，
// 以 string 读写（simple protocol 下 []byte 会按 bytea 编码）。

// categoryColumns 是 product_category 读取（含标准模板）与 RETURNING 的列（禁止 SELECT * / RETURNING *）。
var categoryColumns = []string{
	"id", "code", "display_name", "description", "parent_id", "sort_order", "thing_model", "thing_model_sha256",
	"revision", "created_at", "updated_at", "created_by", "updated_by",
}

// 扩展期只在写入时带上新列，排序、读取与 RETURNING 仍使用原列。
var categoryInsertColumns = append([]string{"sort_order_v2"}, categoryColumns...)

// categoryListColumns 是列表读取的列：不含标准模板（ListCategories 的结果不返回模板）。
var categoryListColumns = []string{
	"id", "code", "display_name", "description", "parent_id", "sort_order", "revision", "created_at", "updated_at",
	"created_by", "updated_by",
}

// categoryModel 对应 product_category（平台级表）。
type categoryModel struct {
	ID          uuid.UUID  `gorm:"column:id;primaryKey"`
	Code        string     `gorm:"column:code"`
	DisplayName string     `gorm:"column:display_name"`
	Description string     `gorm:"column:description"`
	ParentID    *uuid.UUID `gorm:"column:parent_id"`
	SortOrder   int32      `gorm:"column:sort_order"`
	SortOrderV2 *int64     `gorm:"column:sort_order_v2"`
	// ThingModel 为标准模板的规范 TSL 字节；nil 表示没有标准模板。
	ThingModel       *string    `gorm:"column:thing_model"`
	ThingModelSHA256 *string    `gorm:"column:thing_model_sha256"`
	Revision         int64      `gorm:"column:revision"`
	DeletedAt        *time.Time `gorm:"column:deleted_at"`
	CreatedAt        time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt        time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy        string     `gorm:"column:created_by"`
	UpdatedBy        string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (categoryModel) TableName() string { return "product_category" }
