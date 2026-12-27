package data

import (
	"context"
	"slices"
	"strconv"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// scriptSummaryColumns 是仅包含版本摘要的列集，列表查询不读源码。
var scriptSummaryColumns = slices.DeleteFunc(slices.Clone(scriptVersionColumns), func(c string) bool {
	return c == "source"
})

// ScriptRepo 实现 biz.ScriptRepo。源码以 text 原样读写，是否校验摘要由用例决定。
type ScriptRepo struct{ d *Data }

var _ biz.ScriptRepo = (*ScriptRepo)(nil)

// NewScriptRepo 创建解析脚本仓储。
func NewScriptRepo(d *Data) *ScriptRepo { return &ScriptRepo{d: d} }

// CurrentVersion 只取未删除产品的 script_version，避免解码不相关的产品配置。
func (r *ScriptRepo) CurrentVersion(ctx context.Context, tenantID, productID uuid.UUID) (int64, error) {
	q, err := NewProductRepo(r.d).live(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	var row productModel
	err = q.Select("script_version").Where("product.id = ?", productID).Take(&row).Error
	if isNotFound(err) {
		return 0, productNotFound(productID)
	}
	if err != nil {
		return 0, wrap("读取产品的脚本版本号", err)
	}
	return row.ScriptVersion, nil
}

// GetDraft 在尚未首次保存时构造空草稿。
func (r *ScriptRepo) GetDraft(ctx context.Context, tenantID, productID uuid.UUID) (*biz.ScriptDraft, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row scriptDraftModel
	err = tx.Select(scriptDraftColumns).Where("tenant_id = ? AND product_id = ?", tenantID, productID).Take(&row).Error
	if isNotFound(err) {
		return &biz.ScriptDraft{
			TenantID: tenantID, ProductID: productID, SourceSHA256: biz.ScriptDigest(""), Revision: 1,
		}, nil
	}
	if err != nil {
		return nil, wrap("读取脚本草稿", err)
	}
	return &biz.ScriptDraft{
		TenantID: tenantID, ProductID: productID, Source: row.Source, SourceSHA256: row.SourceSHA256,
		BaseVersion: row.BaseVersion, Revision: row.Revision, UpdatedAt: row.UpdatedAt.UTC(),
	}, nil
}

// SaveDraft 在产品行锁保护下执行首次插入或带 revision 条件的更新。
func (r *ScriptRepo) SaveDraft(ctx context.Context, d *biz.ScriptDraft) (*biz.ScriptDraft, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	var res *gorm.DB
	if d.Revision == 1 {
		row := scriptDraftModel{
			ID: r.d.ids.New(), TenantID: d.TenantID, ProductID: d.ProductID,
			Source: d.Source, SourceSHA256: d.SourceSHA256, BaseVersion: d.BaseVersion, Revision: 2,
			CreatedAt: now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
		}
		res = tx.Select(scriptDraftColumns).Create(&row)
		if db.IsUniqueViolation(res.Error, "uk_product_script_draft_tenant_id_product_id") {
			return nil, biz.ErrConflict
		}
	} else {
		res = tx.Model(&scriptDraftModel{}).
			Where("tenant_id = ? AND product_id = ? AND revision = ?", d.TenantID, d.ProductID, d.Revision).
			Updates(map[string]any{
				"source": d.Source, "source_sha256": d.SourceSHA256, "base_version": d.BaseVersion,
				"revision": d.Revision + 1, "updated_at": now, "updated_by": by,
			})
	}
	if res.Error != nil {
		return nil, wrap("写入脚本草稿", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.ErrConflict
	}
	out := *d
	out.Revision, out.UpdatedAt = d.Revision+1, now
	return &out, nil
}

// GetVersion 按记录 ID 读版本。
func (r *ScriptRepo) GetVersion(ctx context.Context, tenantID, productID, id uuid.UUID) (*biz.ScriptVersion, error) {
	return r.version(ctx, tenantID, productID, id.String(), "id = ?", id)
}

// GetVersionByNumber 按版本号读版本。调用者可按发布时的版本号回源读取旧版本。
func (r *ScriptRepo) GetVersionByNumber(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*biz.ScriptVersion, error) {
	return r.version(ctx, tenantID, productID, strconv.FormatInt(version, 10), "version = ?", version)
}

func (r *ScriptRepo) version(ctx context.Context, tenantID, productID uuid.UUID, label, where string, value any,
) (*biz.ScriptVersion, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row scriptVersionModel
	err = tx.Select(scriptVersionColumns).Where("tenant_id = ? AND product_id = ?", tenantID, productID).
		Where(where, value).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrProductScriptNotFound.WithMetadata("product_id", productID.String(), "version", label)
	}
	if err != nil {
		return nil, wrap("读取脚本版本", err)
	}
	return row.domain(), nil
}

func (row *scriptVersionModel) domain() *biz.ScriptVersion {
	v := &biz.ScriptVersion{
		ID: row.ID, TenantID: row.TenantID, ProductID: row.ProductID, Version: row.Version,
		Source: row.Source, SourceSHA256: row.SourceSHA256, Description: row.Description,
		CreatedAt: row.CreatedAt.UTC(), CreatedBy: row.CreatedBy,
	}
	if row.HasRawToProtocol {
		v.Functions = append(v.Functions, biz.ScriptRawToProtocol)
	}
	if row.HasProtocolToRaw {
		v.Functions = append(v.Functions, biz.ScriptProtocolToRaw)
	}
	if row.HasTransformPayload {
		v.Functions = append(v.Functions, biz.ScriptTransformPayload)
	}
	return v
}

// ListVersions 在数据库中按版本号降序分页，过滤条件与物模型版本相同。
func (r *ScriptRepo) ListVersions(ctx context.Context, tenantID, productID uuid.UUID, lq listing.Query,
) ([]*biz.ScriptVersion, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q := tx.Model(&scriptVersionModel{}).Where("tenant_id = ? AND product_id = ?", tenantID, productID)
	if q, err = db.ApplyFilter(q, lq.Filter, versionListColumns); err != nil {
		return nil, err
	}
	order := []listing.OrderField{{Field: "version", Desc: true}}
	if q, err = db.ApplyOrder(q, nil, versionOrderColumns, order, "id"); err != nil {
		return nil, err
	}
	var rows []scriptVersionModel
	if err := db.ApplyPage(q.Select(scriptSummaryColumns), lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出脚本版本", err)
	}
	out := make([]*biz.ScriptVersion, len(rows))
	for i := range rows {
		out[i] = rows[i].domain()
	}
	return out, nil
}

// InsertVersion 只插入版本，入口按枚举顺序回读。
func (r *ScriptRepo) InsertVersion(ctx context.Context, v *biz.ScriptVersion) (*biz.ScriptVersion, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	row := scriptVersionModel{
		ID: v.ID, TenantID: v.TenantID, ProductID: v.ProductID, Version: v.Version,
		Source: v.Source, SourceSHA256: v.SourceSHA256, Description: v.Description,
		HasRawToProtocol:    slices.Contains(v.Functions, biz.ScriptRawToProtocol),
		HasProtocolToRaw:    slices.Contains(v.Functions, biz.ScriptProtocolToRaw),
		HasTransformPayload: slices.Contains(v.Functions, biz.ScriptTransformPayload),
		CreatedAt:           now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
	}
	err = tx.Select(scriptVersionColumns).Create(&row).Error
	if db.IsUniqueViolation(err, "uk_product_script_version_tenant_id_product_id_version") {
		return nil, biz.ErrConflict.WithMetadata("version", strconv.FormatInt(v.Version, 10))
	}
	if err != nil {
		return nil, wrap("写入脚本版本", err)
	}
	return row.domain(), nil
}

// SetScriptVersion 在发布事务内递增产品 revision 并指向最新版本。
func (r *ScriptRepo) SetScriptVersion(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*biz.Product, error) {
	return NewProductRepo(r.d).update(ctx, tenantID, productID, map[string]any{"script_version": version}, "更新产品的脚本版本")
}
