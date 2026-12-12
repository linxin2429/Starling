package biz

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 品类与标准模板（设计 D3、第 8.2、8.3 节）：平台级两级树，所有租户可读；写方法要求操作者租户为平台租户，
// 事务与审计都记在平台租户名下。标准模板以规范 TSL 字节存储，只在创建产品时复制，之后与产品无关。

// CategoryResourceType 是品类的资源类型（审计 resource_type）。
const CategoryResourceType = "product.iot/Category"

// CategoryResourceName 返回品类资源名 categories/{id}。
func CategoryResourceName(id uuid.UUID) string { return "categories/" + id.String() }

// 品类可更新的字段（UpdateCategory 的掩码，与 Category 的 proto 字段一致）。
const (
	CategoryFieldDisplayName = "display_name"
	CategoryFieldDescription = "description"
	CategoryFieldSortOrder   = "sort_order"
	CategoryFieldThingModel  = "thing_model"
)

// Category 是品类。
type Category struct {
	ID          uuid.UUID
	Code        string
	DisplayName string
	Description string
	// ParentID 为上级品类；uuid.Nil 表示顶级品类。
	ParentID  uuid.UUID
	SortOrder int32
	// Template 为标准模板的规范文档；nil 表示没有标准模板（列表结果不含模板，恒为 nil）。
	Template  *ThingModelDoc
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// CategoryInput 是 CreateCategory 的输入。Template 为 nil 表示没有标准模板。
type CategoryInput struct {
	Code        string
	DisplayName string
	Description string
	ParentID    uuid.UUID
	SortOrder   int32
	Template    *tsl.Model
}

// CategoryUpdate 是 UpdateCategory 的输入：Fields 为规范化后的掩码（CategoryField* 常量），Values 中对应的字段生效；
// thing_model 在掩码中且 Values.Template 为 nil 表示清除标准模板。
type CategoryUpdate struct {
	ID               uuid.UUID
	ExpectedRevision int64
	Fields           []string
	Values           CategoryInput
}

// CategoryList 是品类列表结果。
type CategoryList struct {
	Categories []*Category
	Total      int64
}

// CategoryDeps 是品类用例的依赖。
type CategoryDeps struct {
	Tx         Transactor
	Auditor    Auditor
	Categories CategoryRepo
}

// CategoryUsecase 实现 CategoryService 的业务规则。
type CategoryUsecase struct{ d CategoryDeps }

// NewCategoryUsecase 创建品类用例。
func NewCategoryUsecase(d CategoryDeps) *CategoryUsecase { return &CategoryUsecase{d: d} }

// Get 读取品类（含标准模板）。所有租户可读。
func (uc *CategoryUsecase) Get(ctx context.Context, id uuid.UUID) (*Category, error) {
	var out *Category
	err := uc.d.Tx.InSnapshot(ctx, PlatformTenantID, func(ctx context.Context) error {
		c, err := uc.d.Categories.GetCategory(ctx, id, LockNone)
		out = c
		return err
	})
	return out, err
}

// List 列出品类（不含标准模板）。
func (uc *CategoryUsecase) List(ctx context.Context, q listing.Query) (*CategoryList, error) {
	out := &CategoryList{}
	err := uc.d.Tx.InSnapshot(ctx, PlatformTenantID, func(ctx context.Context) error {
		var err error
		if out.Categories, err = uc.d.Categories.ListCategories(ctx, q); err != nil {
			return err
		}
		out.Total, err = uc.d.Categories.CountCategories(ctx, q.Filter)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Create 创建品类（平台级接口）。上级品类须存在且为顶级品类（只允许两级）；标准模板经 CanonicalTemplate 校验。
func (uc *CategoryUsecase) Create(ctx context.Context, in CategoryInput) (*Category, error) {
	if !IsPlatformActor(ctx) {
		return nil, ErrPlatformOnly
	}
	switch {
	case in.Code == "":
		return nil, InvalidField("category.code", "不能为空")
	case in.DisplayName == "":
		return nil, InvalidField("category.display_name", "不能为空")
	}
	c := &Category{
		Code: in.Code, DisplayName: in.DisplayName, Description: in.Description, ParentID: in.ParentID,
		SortOrder: in.SortOrder,
	}
	if in.Template != nil {
		doc, err := CanonicalTemplate(in.Template)
		if err != nil {
			return nil, err
		}
		c.Template = &doc
	}
	var out *Category
	err := uc.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		if c.ParentID != uuid.Nil {
			// FOR SHARE：与删除上级品类（FOR UPDATE 后检查子品类）串行化
			parent, err := uc.d.Categories.GetCategory(ctx, c.ParentID, LockShare)
			if err != nil {
				return err
			}
			if parent.ParentID != uuid.Nil {
				return InvalidField("category.parent", "上级品类须为顶级品类（只允许两级）")
			}
		}
		created, err := uc.d.Categories.InsertCategory(ctx, c)
		if err != nil {
			return err
		}
		out = created
		return uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: PlatformTenantID, Entity: "category", Action: "created", ResourceType: CategoryResourceType,
			ResourceName: CategoryResourceName(created.ID), New: created,
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Update 按掩码更新品类（平台级接口）。合并后与当前相同时幂等返回（不写库、不审计）。
func (uc *CategoryUsecase) Update(ctx context.Context, in CategoryUpdate) (*Category, error) {
	if !IsPlatformActor(ctx) {
		return nil, ErrPlatformOnly
	}
	var tmpl *ThingModelDoc
	if slices.Contains(in.Fields, CategoryFieldThingModel) && in.Values.Template != nil {
		doc, err := CanonicalTemplate(in.Values.Template)
		if err != nil {
			return nil, err
		}
		tmpl = &doc
	}
	if slices.Contains(in.Fields, CategoryFieldDisplayName) && in.Values.DisplayName == "" {
		return nil, InvalidField("category.display_name", "不能为空")
	}
	var out *Category
	err := uc.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		cur, err := uc.d.Categories.GetCategory(ctx, in.ID, LockUpdate)
		if err != nil {
			return err
		}
		if in.ExpectedRevision != 0 && in.ExpectedRevision != cur.Revision {
			return ErrConflict
		}
		next := applyCategoryFields(*cur, in, tmpl)
		changed := changedCategoryFields(cur, &next)
		if len(changed) == 0 {
			out = cur
			return nil
		}
		updated, err := uc.d.Categories.UpdateCategory(ctx, &next)
		if err != nil {
			return err
		}
		out = updated
		return uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: PlatformTenantID, Entity: "category", Action: "updated", ResourceType: CategoryResourceType,
			ResourceName: CategoryResourceName(cur.ID), Old: cur, New: updated, ChangedFields: changed,
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// applyCategoryFields 返回 c 中掩码字段替换为 in.Values 取值（模板为已规范化的 tmpl，nil 表示清除）后的品类。
func applyCategoryFields(c Category, in CategoryUpdate, tmpl *ThingModelDoc) Category {
	for _, f := range in.Fields {
		switch f {
		case CategoryFieldDisplayName:
			c.DisplayName = in.Values.DisplayName
		case CategoryFieldDescription:
			c.Description = in.Values.Description
		case CategoryFieldSortOrder:
			c.SortOrder = in.Values.SortOrder
		case CategoryFieldThingModel:
			c.Template = tmpl
		}
	}
	return c
}

// changedCategoryFields 返回可更新字段中取值不同的字段；模板按摘要比较。审计值不含模板全文（可达 512 KiB，超过审计
// 单值上限，D16），模板的变化只体现在 changed_fields 中。
func changedCategoryFields(a, b *Category) []string {
	var out []string
	if a.DisplayName != b.DisplayName {
		out = append(out, CategoryFieldDisplayName)
	}
	if a.Description != b.Description {
		out = append(out, CategoryFieldDescription)
	}
	if a.SortOrder != b.SortOrder {
		out = append(out, CategoryFieldSortOrder)
	}
	if templateSHA(a.Template) != templateSHA(b.Template) {
		out = append(out, CategoryFieldThingModel)
	}
	return out
}

func templateSHA(d *ThingModelDoc) string {
	if d == nil {
		return ""
	}
	return d.SHA256
}

// Delete 软删除品类（平台级接口）。有未删除的子品类时返回 CATEGORY_HAS_CHILDREN；已引用该品类的产品不受影响。
func (uc *CategoryUsecase) Delete(ctx context.Context, id uuid.UUID, expectedRevision int64) error {
	if !IsPlatformActor(ctx) {
		return ErrPlatformOnly
	}
	return uc.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		cur, err := uc.d.Categories.GetCategory(ctx, id, LockUpdate)
		if err != nil {
			return err
		}
		if expectedRevision != 0 && expectedRevision != cur.Revision {
			return ErrConflict
		}
		has, err := uc.d.Categories.HasChildren(ctx, id)
		if err != nil {
			return err
		}
		if has {
			return ErrCategoryHasChildren.WithMetadata("category_id", id.String())
		}
		if err := uc.d.Categories.SoftDeleteCategory(ctx, id); err != nil {
			return err
		}
		return uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: PlatformTenantID, Entity: "category", Action: "deleted", ResourceType: CategoryResourceType,
			ResourceName: CategoryResourceName(id), Old: cur,
		})
	})
}
