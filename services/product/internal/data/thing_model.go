package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// constraintVersionNumber 是同一产品内版本号唯一的约束（索引）名。
const constraintVersionNumber = "uk_product_tsl_version_tenant_id_product_id_version"

// versionListColumns 是 ListVersions 的过滤字段白名单（PG-39）。
var versionListColumns = map[string]db.FilterColumn{
	"version": {Name: "version", Kind: db.ColInt},
}

// versionOrderColumns 是版本列表的排序列（固定按版本号降序，不支持自定义排序）。
var versionOrderColumns = map[string]db.FilterColumn{"version": versionListColumns["version"]}

// versionSummaryColumns 是不含文档内容的版本列（列表与只需要摘要的读取）。
var versionSummaryColumns = slices.DeleteFunc(slices.Clone(versionColumns), func(c string) bool {
	return c == "content"
})

// ThingModelRepo 实现 biz.ThingModelRepo：草稿、版本与台账（设计第 5.4、5.5、8.2 节）。文档以写入方的规范字节原样
// 存入 text 列，读出时核对 content_sha256；全部查询带显式的 tenant_id 条件（RLS 之外的第二道约束）。
type ThingModelRepo struct{ d *Data }

var _ biz.ThingModelRepo = (*ThingModelRepo)(nil)

// NewThingModelRepo 创建物模型仓储。
func NewThingModelRepo(d *Data) *ThingModelRepo { return &ThingModelRepo{d: d} }

// checkDoc 核对文档与摘要：不一致说明数据损坏，不返回内容（第 5.5 节）。
func checkDoc(content, sha, what string, productID uuid.UUID) (biz.ThingModelDoc, error) {
	if tsl.Digest([]byte(content)) != sha {
		return biz.ThingModelDoc{}, errorx.Internal(errorx.ReasonInternal, what+"的内容与摘要不一致").
			WithMetadata("product_id", productID.String())
	}
	return biz.ThingModelDoc{Content: []byte(content), SHA256: sha}, nil
}

// GetDraft 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) GetDraft(ctx context.Context, tenantID, productID uuid.UUID) (*biz.ThingModelDraft, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row draftModel
	err = tx.Select(draftColumns).Where("tenant_id = ? AND product_id = ?", tenantID, productID).Take(&row).Error
	if isNotFound(err) {
		return nil, errorx.Internal(errorx.ReasonInternal, "产品缺少物模型草稿").
			WithMetadata("product_id", productID.String())
	}
	if err != nil {
		return nil, wrap("读取物模型草稿", err)
	}
	return draftFromModel(&row)
}

func draftFromModel(row *draftModel) (*biz.ThingModelDraft, error) {
	doc, err := checkDoc(row.Content, row.ContentSHA256, "物模型草稿", row.ProductID)
	if err != nil {
		return nil, err
	}
	return &biz.ThingModelDraft{
		TenantID: row.TenantID, ProductID: row.ProductID, Doc: doc, BaseVersion: row.BaseVersion,
		Revision: row.Revision, UpdatedAt: row.UpdatedAt.UTC(), UpdatedBy: row.UpdatedBy,
	}, nil
}

// UpdateDraft 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) UpdateDraft(ctx context.Context, d *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row draftModel
	res := tx.Model(&row).Clauses(returning(draftColumns...)).
		Where("tenant_id = ? AND product_id = ? AND revision = ?", d.TenantID, d.ProductID, d.Revision).
		Updates(map[string]any{
			"content": string(d.Doc.Content), "content_sha256": d.Doc.SHA256, "base_version": d.BaseVersion,
			"revision": gorm.Expr("revision + 1"), "updated_at": storedNow(r.d), "updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return nil, wrap("更新物模型草稿", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.ErrConflict
	}
	return draftFromModel(&row)
}

// GetLedger 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) GetLedger(ctx context.Context, tenantID, productID uuid.UUID) (*tsl.Ledger, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row ledgerModel
	err = tx.Select("version", "ledger").Where("tenant_id = ? AND product_id = ?", tenantID, productID).
		Take(&row).Error
	if isNotFound(err) {
		return nil, errorx.Internal(errorx.ReasonInternal, "产品缺少物模型发布台账").
			WithMetadata("product_id", productID.String())
	}
	if err != nil {
		return nil, wrap("读取物模型发布台账", err)
	}
	l, err := tsl.UnmarshalLedger([]byte(row.Ledger))
	switch {
	case errors.Is(err, tsl.ErrUnsupported):
		// 较新副本写入了本副本不认识的台账格式：拒绝规划而不是写丢字段，滚动升级期间重试落到新副本（第 5.5 节）
		return nil, biz.ErrUnavailable.WithCause(err).WithMetadata("product_id", productID.String())
	case err != nil:
		return nil, errorx.Internal(errorx.ReasonInternal, "物模型发布台账已损坏").WithCause(err).
			WithMetadata("product_id", productID.String())
	case l.Version() != row.Version:
		return nil, errorx.Internal(errorx.ReasonInternal, "物模型发布台账的版本与记录不一致").
			WithMetadata("product_id", productID.String())
	}
	return l, nil
}

// SaveLedger 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) SaveLedger(ctx context.Context, tenantID, productID uuid.UUID, l *tsl.Ledger) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(l)
	if err != nil {
		return fmt.Errorf("编码物模型发布台账: %w", err)
	}
	rowBytes, columns := l.RowBytes(), 1+len(l.Columns())+tsl.TagColumns
	res := tx.Model(&ledgerModel{}).
		Where("tenant_id = ? AND product_id = ? AND version = ?", tenantID, productID, l.Version()-1).
		Updates(map[string]any{
			"version": l.Version(), "ledger": string(raw), "revision": gorm.Expr("revision + 1"),
			"row_bytes": rowBytes, "row_bytes_v2": int64(rowBytes),
			"column_count": columns, "column_count_v2": int64(columns),
			"updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return wrap("更新物模型发布台账", res.Error)
	}
	if res.RowsAffected == 0 {
		return errorx.Internal(errorx.ReasonInternal, "物模型发布台账缺失或版本不连续").
			WithMetadata("product_id", productID.String(), "version", strconv.FormatInt(l.Version(), 10))
	}
	return nil
}

func versionNotFound(productID uuid.UUID, version string) error {
	return biz.ErrThingModelVersionNotFound.WithMetadata("product_id", productID.String(), "version", version)
}

// GetVersion 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) GetVersion(ctx context.Context, tenantID, productID, id uuid.UUID,
) (*biz.ThingModelVersion, error) {
	return r.getVersion(ctx, productID, id.String(), versionColumns,
		"tenant_id = ? AND product_id = ? AND id = ?", tenantID, productID, id)
}

// GetVersionByNumber 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) GetVersionByNumber(ctx context.Context, tenantID, productID uuid.UUID, version int64,
	withContent bool,
) (*biz.ThingModelVersion, error) {
	cols := versionSummaryColumns
	if withContent {
		cols = versionColumns
	}
	return r.getVersion(ctx, productID, strconv.FormatInt(version, 10), cols,
		"tenant_id = ? AND product_id = ? AND version = ?", tenantID, productID, version)
}

func (r *ThingModelRepo) getVersion(ctx context.Context, productID uuid.UUID, label string, cols []string,
	where string, args ...any,
) (*biz.ThingModelVersion, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var row versionModel
	err = tx.Select(cols).Where(where, args...).Take(&row).Error
	if isNotFound(err) {
		return nil, versionNotFound(productID, label)
	}
	if err != nil {
		return nil, wrap("读取物模型版本", err)
	}
	return versionFromModel(&row, slices.Contains(cols, "content"))
}

func versionFromModel(row *versionModel, withContent bool) (*biz.ThingModelVersion, error) {
	doc := biz.ThingModelDoc{SHA256: row.ContentSHA256}
	if withContent {
		var err error
		if doc, err = checkDoc(row.Content, row.ContentSHA256, "物模型版本", row.ProductID); err != nil {
			return nil, err
		}
	}
	return &biz.ThingModelVersion{
		ID: row.ID, TenantID: row.TenantID, ProductID: row.ProductID, Version: row.Version, Doc: doc,
		Description: row.Description, RowBytes: int(row.RowBytes), ColumnCount: int(row.ColumnCount),
		ChargedBytes: row.ChargedBytes, CreatedAt: row.CreatedAt.UTC(), CreatedBy: row.CreatedBy,
	}, nil
}

// ListVersions 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) ListVersions(ctx context.Context, tenantID, productID uuid.UUID, lq listing.Query,
) ([]*biz.ThingModelVersion, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q := tx.Model(&versionModel{}).Where("tenant_id = ? AND product_id = ?", tenantID, productID)
	if q, err = db.ApplyFilter(q, lq.Filter, versionListColumns); err != nil {
		return nil, err
	}
	order := []listing.OrderField{{Field: "version", Desc: true}}
	if q, err = db.ApplyOrder(q, nil, versionOrderColumns, order, "id"); err != nil {
		return nil, err
	}
	var rows []versionModel
	if err := db.ApplyPage(q.Select(versionSummaryColumns), lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出物模型版本", err)
	}
	out := make([]*biz.ThingModelVersion, 0, len(rows))
	for i := range rows {
		v, err := versionFromModel(&rows[i], false)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// InsertVersion 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) InsertVersion(ctx context.Context, v *biz.ThingModelVersion,
) (*biz.ThingModelVersion, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	row := versionModel{
		ID: v.ID, TenantID: v.TenantID, ProductID: v.ProductID, Version: v.Version, Content: string(v.Doc.Content),
		ContentSHA256: v.Doc.SHA256, Description: v.Description, RowBytes: clampInt32(v.RowBytes),
		ColumnCount: clampInt32(v.ColumnCount), ChargedBytes: v.ChargedBytes, CreatedAt: now, UpdatedAt: now,
		CreatedBy: by, UpdatedBy: by,
	}
	row.RowBytesV2, row.ColumnCountV2 = new(int64(row.RowBytes)), new(int64(row.ColumnCount))
	err = tx.Select(versionInsertColumns).Create(&row).Error
	if db.IsUniqueViolation(err, constraintVersionNumber) {
		// 版本号唯一约束是 D6 加锁顺序之外的兜底：同一产品的版本号已被占用，按并发修改返回 CONFLICT
		return nil, biz.ErrConflict.WithMetadata("version", strconv.FormatInt(v.Version, 10))
	}
	if err != nil {
		return nil, wrap("写入物模型版本", err)
	}
	out := *v
	out.CreatedAt, out.CreatedBy = now, by
	return &out, nil
}

// clampInt32 把行长与列数转换为 integer 列的值（发布预算保证二者远小于 int32 上限）。
func clampInt32(v int) int32 {
	if v > 1<<31-1 {
		return 1<<31 - 1
	}
	return int32(v) //nolint:gosec // 上方已截断上限，取值非负
}

// SetThingModelVersion 实现 biz.ThingModelRepo。
func (r *ThingModelRepo) SetThingModelVersion(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*biz.Product, error) {
	products := ProductRepo{d: r.d}
	return products.update(ctx, tenantID, productID, map[string]any{"thing_model_version": version},
		"更新产品的物模型版本")
}
