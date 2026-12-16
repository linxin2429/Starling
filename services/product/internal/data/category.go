package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// constraintCategoryCode 是品类编码的唯一约束（含已删除行，编码不复用）。
const constraintCategoryCode = "uk_product_category_code"

// categoryFieldParent 是按上级品类过滤的字段：取值为上级品类 ID（service 层已从资源名解析），空串表示顶级品类。
const categoryFieldParent = "parent"

// categoryFilterColumns 是 ListCategories / CountCategories 的过滤字段白名单（PG-39）；parent 单独处理（空串表示 IS NULL）。
var categoryFilterColumns = map[string]db.FilterColumn{
	"code":         {Name: "code", Kind: db.ColText},
	"display_name": {Name: "display_name", Kind: db.ColText},
}

// categoryOrderColumns 是可排序字段。
var categoryOrderColumns = map[string]db.FilterColumn{
	"sort_order":  {Name: "sort_order", Kind: db.ColInt},
	"code":        {Name: "code", Kind: db.ColText},
	"create_time": {Name: "created_at", Kind: db.ColTime},
}

// defaultCategoryOrder 是列表的默认排序：同级排序升序（tiebreak 为 id）。
var defaultCategoryOrder = []listing.OrderField{{Field: "sort_order"}}

// CategoryRepo 实现 biz.CategoryRepo（平台级表 product_category，不受 RLS 约束；写入只来自平台租户的品类写方法）。
type CategoryRepo struct{ d *Data }

var _ biz.CategoryRepo = (*CategoryRepo)(nil)

// NewCategoryRepo 创建品类仓储。
func NewCategoryRepo(d *Data) *CategoryRepo { return &CategoryRepo{d: d} }

func categoryNotFound(id uuid.UUID) error {
	return biz.ErrCategoryNotFound.WithMetadata("category_id", id.String())
}

// live 返回未删除品类的查询。
func (r *CategoryRepo) live(ctx context.Context) (*gorm.DB, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	return tx.Model(&categoryModel{}).Where("deleted_at IS NULL"), nil
}

// GetCategory 实现 biz.CategoryRepo。
func (r *CategoryRepo) GetCategory(ctx context.Context, id uuid.UUID, lock biz.LockMode) (*biz.Category, error) {
	q, err := r.live(ctx)
	if err != nil {
		return nil, err
	}
	if q, err = withLock(q.Select(categoryColumns).Where("id = ?", id), lock); err != nil {
		return nil, err
	}
	var row categoryModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, categoryNotFound(id)
	}
	if err != nil {
		return nil, wrap("读取品类", err)
	}
	return categoryFromModel(&row)
}

// filtered 返回按过滤条件约束的未删除品类查询。
func (r *CategoryRepo) filtered(ctx context.Context, filter []listing.FilterCondition) (*gorm.DB, error) {
	q, err := r.live(ctx)
	if err != nil {
		return nil, err
	}
	var rest []listing.FilterCondition
	for _, c := range filter {
		if c.Field != categoryFieldParent {
			rest = append(rest, c)
			continue
		}
		if q, err = parentCondition(q, c); err != nil {
			return nil, err
		}
	}
	return db.ApplyFilter(q, rest, categoryFilterColumns)
}

// parentCondition 追加按上级品类的过滤：只支持 = 与 !=，空串表示顶级品类（parent_id IS NULL）。
func parentCondition(q *gorm.DB, c listing.FilterCondition) (*gorm.DB, error) {
	if c.Prefix || c.Op != listing.OpEq && c.Op != listing.OpNe {
		return q, biz.InvalidField("filter", "字段 parent 只支持 = 与 !=")
	}
	if c.Value == "" {
		if c.Op == listing.OpEq {
			return q.Where("parent_id IS NULL"), nil
		}
		return q.Where("parent_id IS NOT NULL"), nil
	}
	id, err := uuid.Parse(c.Value)
	if err != nil {
		return q, biz.InvalidField("filter", "字段 parent 的取值非法")
	}
	if c.Op == listing.OpEq {
		return q.Where("parent_id = ?", id), nil
	}
	return q.Where("parent_id IS DISTINCT FROM ?", id), nil
}

// ListCategories 实现 biz.CategoryRepo。
func (r *CategoryRepo) ListCategories(ctx context.Context, lq listing.Query) ([]*biz.Category, error) {
	q, err := r.filtered(ctx, lq.Filter)
	if err != nil {
		return nil, err
	}
	if q, err = db.ApplyOrder(q, lq.OrderBy, categoryOrderColumns, defaultCategoryOrder, "id"); err != nil {
		return nil, err
	}
	var rows []categoryModel
	if err := db.ApplyPage(q.Select(categoryListColumns), lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出品类", err)
	}
	out := make([]*biz.Category, 0, len(rows))
	for i := range rows {
		c, err := categoryFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// CountCategories 实现 biz.CategoryRepo。
func (r *CategoryRepo) CountCategories(ctx context.Context, filter []listing.FilterCondition) (int64, error) {
	q, err := r.filtered(ctx, filter)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计品类", err)
	}
	return n, nil
}

// InsertCategory 实现 biz.CategoryRepo：ID 由本层生成。
func (r *CategoryRepo) InsertCategory(ctx context.Context, c *biz.Category) (*biz.Category, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	row := categoryModel{
		ID: r.d.ids.New(), Code: c.Code, DisplayName: c.DisplayName, Description: c.Description,
		ParentID: uuidPtr(c.ParentID), SortOrder: c.SortOrder, SortOrderV2: new(int64(c.SortOrder)),
		Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
	}
	row.ThingModel, row.ThingModelSHA256 = templateColumns(c.Template)
	err = tx.Select(categoryInsertColumns).Create(&row).Error
	if db.IsUniqueViolation(err, constraintCategoryCode) {
		return nil, biz.ErrCategoryCodeDuplicated.WithMetadata("code", c.Code)
	}
	if err != nil {
		return nil, wrap("创建品类", err)
	}
	return categoryFromModel(&row)
}

// UpdateCategory 实现 biz.CategoryRepo。
func (r *CategoryRepo) UpdateCategory(ctx context.Context, c *biz.Category) (*biz.Category, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	tmpl, sha := templateColumns(c.Template)
	var row categoryModel
	res := tx.Model(&row).Clauses(returning(categoryColumns...)).
		Where("id = ? AND deleted_at IS NULL", c.ID).Updates(map[string]any{
		"display_name": c.DisplayName, "description": c.Description,
		"sort_order": c.SortOrder, "sort_order_v2": int64(c.SortOrder),
		"thing_model": tmpl, "thing_model_sha256": sha, "revision": gorm.Expr("revision + 1"),
		"updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
	})
	if res.Error != nil {
		return nil, wrap("更新品类", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, categoryNotFound(c.ID)
	}
	return categoryFromModel(&row)
}

// SoftDeleteCategory 实现 biz.CategoryRepo。
func (r *CategoryRepo) SoftDeleteCategory(ctx context.Context, id uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	now := r.d.now()
	res := tx.Model(&categoryModel{}).Where("id = ? AND deleted_at IS NULL", id).Updates(map[string]any{
		"deleted_at": now, "sort_order_v2": gorm.Expr("sort_order"), "revision": gorm.Expr("revision + 1"),
		"updated_at": now, "updated_by": biz.CreatedBy(ctx),
	})
	if res.Error != nil {
		return wrap("删除品类", res.Error)
	}
	if res.RowsAffected == 0 {
		return categoryNotFound(id)
	}
	return nil
}

// HasChildren 实现 biz.CategoryRepo。
func (r *CategoryRepo) HasChildren(ctx context.Context, id uuid.UUID) (bool, error) {
	q, err := r.live(ctx)
	if err != nil {
		return false, err
	}
	var ids []uuid.UUID
	if err := q.Where("parent_id = ?", id).Limit(1).Pluck("id", &ids).Error; err != nil {
		return false, wrap("查询子品类", err)
	}
	return len(ids) > 0, nil
}

// templateColumns 返回标准模板的 thing_model 与 thing_model_sha256 列值（没有模板时都为 NULL）。
func templateColumns(d *biz.ThingModelDoc) (content, sha *string) {
	if d == nil {
		return nil, nil
	}
	c := string(d.Content)
	return &c, &d.SHA256
}

func categoryFromModel(row *categoryModel) (*biz.Category, error) {
	c := &biz.Category{
		ID: row.ID, Code: row.Code, DisplayName: row.DisplayName, Description: row.Description,
		ParentID: derefUUID(row.ParentID), SortOrder: row.SortOrder, Revision: row.Revision,
		CreatedAt: row.CreatedAt.UTC(), UpdatedAt: row.UpdatedAt.UTC(),
	}
	if row.ThingModel != nil {
		// 模板会原样写入新产品的草稿：摘要不一致说明数据损坏，拒绝使用（第 5.5 节）
		if row.ThingModelSHA256 == nil || tsl.Digest([]byte(*row.ThingModel)) != *row.ThingModelSHA256 {
			return nil, fmt.Errorf("品类 %s 的标准模板与摘要不一致", row.ID)
		}
		c.Template = &biz.ThingModelDoc{Content: []byte(*row.ThingModel), SHA256: *row.ThingModelSHA256}
	}
	return c, nil
}
