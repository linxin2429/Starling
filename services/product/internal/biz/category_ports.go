package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

//go:generate mockgen -source=category_ports.go -destination=mock/mock_category.go -package=mock

// CategoryRepo 是品类仓储（平台级表 product_category，不受 RLS 约束）。只返回未删除的品类：不存在或已删除返回
// ErrCategoryNotFound。全部方法只在 Transactor 的事务内工作。
type CategoryRepo interface {
	// GetCategory 读取品类（含标准模板）。
	GetCategory(ctx context.Context, id uuid.UUID, lock LockMode) (*Category, error)
	// ListCategories 按过滤、排序与分页列出品类（不含标准模板）。
	ListCategories(ctx context.Context, q listing.Query) ([]*Category, error)
	// CountCategories 统计满足过滤条件的品类数。
	CountCategories(ctx context.Context, filter []listing.FilterCondition) (int64, error)
	// InsertCategory 写入新品类；编码已被占用（含已删除的品类）返回 CATEGORY_CODE_DUPLICATED。
	InsertCategory(ctx context.Context, c *Category) (*Category, error)
	// UpdateCategory 写入 c 的可变字段（显示名、描述、排序、标准模板），revision + 1，返回更新后的品类。
	UpdateCategory(ctx context.Context, c *Category) (*Category, error)
	// SoftDeleteCategory 软删除品类。
	SoftDeleteCategory(ctx context.Context, id uuid.UUID) error
	// HasChildren 判断品类是否有未删除的子品类。
	HasChildren(ctx context.Context, id uuid.UUID) (bool, error)
}
