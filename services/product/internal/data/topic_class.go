package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// constraintTopicClassPath 是同一产品内 Topic 类 path 唯一的约束（索引）名。
const constraintTopicClassPath = "uk_product_topic_class_tenant_id_product_id_path"

// TopicClassRepo 实现 biz.TopicClassRepo（设计第 8.2 节 product_topic_class）。全部查询带显式的 tenant_id 与 product_id
// 条件（RLS 之外的第二道约束；子资源必须属于路径中的产品，第 14 节 BOLA）。
type TopicClassRepo struct{ d *Data }

var _ biz.TopicClassRepo = (*TopicClassRepo)(nil)

// NewTopicClassRepo 创建 Topic 类仓储。
func NewTopicClassRepo(d *Data) *TopicClassRepo { return &TopicClassRepo{d: d} }

func topicClassNotFound(id uuid.UUID) error {
	return biz.ErrTopicClassNotFound.WithMetadata("topic_class_id", id.String())
}

// ofProduct 返回产品的 Topic 类查询。
func (r *TopicClassRepo) ofProduct(ctx context.Context, tenantID, productID uuid.UUID) (*gorm.DB, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	return tx.Model(&topicClassModel{}).Where("tenant_id = ? AND product_id = ?", tenantID, productID), nil
}

// GetTopicClass 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) GetTopicClass(ctx context.Context, tenantID, productID, id uuid.UUID,
) (*biz.TopicClass, error) {
	q, err := r.ofProduct(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	var row topicClassModel
	err = q.Select(topicClassColumns).Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, topicClassNotFound(id)
	}
	if err != nil {
		return nil, wrap("读取 Topic 类", err)
	}
	return topicClassFromModel(&row), nil
}

// ListTopicClasses 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) ListTopicClasses(ctx context.Context, tenantID, productID uuid.UUID,
) ([]*biz.TopicClass, error) {
	q, err := r.ofProduct(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	var rows []topicClassModel
	if err := q.Select(topicClassColumns).Order("path").Find(&rows).Error; err != nil {
		return nil, wrap("列出 Topic 类", err)
	}
	out := make([]*biz.TopicClass, 0, len(rows))
	for i := range rows {
		out = append(out, topicClassFromModel(&rows[i]))
	}
	return out, nil
}

// CountTopicClasses 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) CountTopicClasses(ctx context.Context, tenantID, productID uuid.UUID) (int, error) {
	q, err := r.ofProduct(ctx, tenantID, productID)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计 Topic 类", err)
	}
	return int(n), nil
}

// InsertTopicClass 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) InsertTopicClass(ctx context.Context, c *biz.TopicClass) (*biz.TopicClass, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	row := topicClassModel{
		ID: c.ID, TenantID: c.TenantID, ProductID: c.ProductID, Path: c.Path, Access: string(c.Access),
		Description: c.Description, IsScriptEnabled: c.ScriptEnabled, Revision: 1,
		CreatedAt: now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
	}
	err = tx.Select(topicClassColumns).Create(&row).Error
	if db.IsUniqueViolation(err, constraintTopicClassPath) {
		return nil, biz.ErrTopicClassPathDuplicated.WithMetadata("path", c.Path)
	}
	if err != nil {
		return nil, wrap("创建 Topic 类", err)
	}
	return topicClassFromModel(&row), nil
}

// UpdateTopicClass 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) UpdateTopicClass(ctx context.Context, c *biz.TopicClass) (*biz.TopicClass, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row topicClassModel
	res := tx.Model(&row).Clauses(returning(topicClassColumns...)).
		Where("tenant_id = ? AND product_id = ? AND id = ? AND revision = ?", c.TenantID, c.ProductID, c.ID,
			c.Revision).
		Updates(map[string]any{
			"access": string(c.Access), "description": c.Description, "is_script_enabled": c.ScriptEnabled,
			"revision":   gorm.Expr("revision + 1"),
			"updated_at": storedNow(r.d), "updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return nil, wrap("更新 Topic 类", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.ErrConflict
	}
	return topicClassFromModel(&row), nil
}

// DeleteTopicClass 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) DeleteTopicClass(ctx context.Context, tenantID, productID, id uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	res := tx.Where("tenant_id = ? AND product_id = ? AND id = ?", tenantID, productID, id).Delete(&topicClassModel{})
	if res.Error != nil {
		return wrap("删除 Topic 类", res.Error)
	}
	if res.RowsAffected == 0 {
		return topicClassNotFound(id)
	}
	return nil
}

// TouchProduct 实现 biz.TopicClassRepo。
func (r *TopicClassRepo) TouchProduct(ctx context.Context, tenantID, productID uuid.UUID) (*biz.Product, error) {
	products := ProductRepo{d: r.d}
	return products.update(ctx, tenantID, productID, map[string]any{}, "递增产品的 revision")
}

func topicClassFromModel(row *topicClassModel) *biz.TopicClass {
	return &biz.TopicClass{
		ID: row.ID, TenantID: row.TenantID, ProductID: row.ProductID, Path: row.Path,
		Access: biz.TopicAccess(row.Access), Description: row.Description,
		ScriptEnabled: row.IsScriptEnabled, Revision: row.Revision,
		CreatedAt: row.CreatedAt.UTC(), UpdatedAt: row.UpdatedAt.UTC(), CreatedBy: row.CreatedBy,
		UpdatedBy: row.UpdatedBy,
	}
}
