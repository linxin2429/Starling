package data

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// ProductInitRepo 实现 biz.ProductInitRepo：创建 / 复制产品时初始化物模型草稿、发布台账与 Topic 类（设计第 6.1 节）。
// 草稿以规范字节原样写入 text 列；复制时以 INSERT … SELECT 在库内复制源草稿的字节，读出的内容与摘要与源产品相同。
type ProductInitRepo struct{ d *Data }

var _ biz.ProductInitRepo = (*ProductInitRepo)(nil)

// NewProductInitRepo 创建初始化仓储。
func NewProductInitRepo(d *Data) *ProductInitRepo { return &ProductInitRepo{d: d} }

// InitThingModel 实现 biz.ProductInitRepo。
func (r *ProductInitRepo) InitThingModel(ctx context.Context, tenantID, productID uuid.UUID, doc biz.ThingModelDoc,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	draft := draftModel{
		ID: r.d.ids.New(), TenantID: tenantID, ProductID: productID, Content: string(doc.Content),
		ContentSHA256: doc.SHA256, Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
	}
	if err := tx.Select(draftColumns).Create(&draft).Error; err != nil {
		return wrap("创建物模型草稿", err)
	}
	return r.insertEmptyLedger(ctx, tenantID, productID)
}

// 空台账的行长（只有 ts）与列数（ts 与标签），与 tsl.Ledger 零值的 RowBytes 及 Plan 的 ColumnCount 同口径。
const (
	emptyLedgerRowBytes = tsl.TimestampBytes
	emptyLedgerColumns  = 1 + tsl.TagColumns
)

// insertEmptyLedger 写入从未发布的空台账（版本 0，行长只含 ts，列数含 ts 与标签）。
func (r *ProductInitRepo) insertEmptyLedger(ctx context.Context, tenantID, productID uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(&tsl.Ledger{})
	if err != nil {
		return fmt.Errorf("编码空台账: %w", err)
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	row := ledgerModel{
		ID: r.d.ids.New(), TenantID: tenantID, ProductID: productID, Ledger: string(raw),
		RowBytes: emptyLedgerRowBytes, ColumnCount: emptyLedgerColumns,
		RowBytesV2: new(int64(emptyLedgerRowBytes)), ColumnCountV2: new(int64(emptyLedgerColumns)),
		Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
	}
	if err := tx.Select(ledgerColumns).Create(&row).Error; err != nil {
		return wrap("创建物模型台账", err)
	}
	return nil
}

// copyDraftSQL 在库内复制源产品的草稿字节（base_version 归零、revision 为 1），返回草稿的字节数。
var copyDraftSQL = `INSERT INTO product_tsl_draft (` + columnList(draftColumns) + `)
SELECT ?, tenant_id, ?, content, content_sha256, 0, 1, ?, ?, ?, ?
FROM product_tsl_draft WHERE tenant_id = ? AND product_id = ?
RETURNING octet_length(content)`

// CopyFromProduct 实现 biz.ProductInitRepo。
func (r *ProductInitRepo) CopyFromProduct(ctx context.Context, tenantID, sourceID, productID uuid.UUID,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	var sizes []int64
	err = tx.Raw(copyDraftSQL, r.d.ids.New(), productID, now, now, by, by, tenantID, sourceID).Scan(&sizes).Error
	if err != nil {
		return 0, wrap("复制物模型草稿", err)
	}
	if len(sizes) != 1 {
		return 0, errorx.Internal(errorx.ReasonInternal, "源产品缺少物模型草稿").
			WithMetadata("product_id", sourceID.String())
	}
	if err := r.insertEmptyLedger(ctx, tenantID, productID); err != nil {
		return 0, err
	}
	scriptBytes, err := r.copyScript(ctx, tenantID, sourceID, productID)
	if err != nil {
		return 0, err
	}
	sizes[0] += scriptBytes
	var classes []topicClassModel
	err = tx.Select(topicClassColumns).Where("tenant_id = ? AND product_id = ?", tenantID, sourceID).
		Order("created_at, id").Find(&classes).Error
	if err != nil {
		return 0, wrap("读取源产品的 Topic 类", err)
	}
	if len(classes) == 0 {
		return sizes[0], nil
	}
	for i := range classes {
		c := &classes[i]
		c.IsScriptEnabled = false
		c.ID, c.ProductID, c.Revision = r.d.ids.New(), productID, 1
		c.CreatedAt, c.UpdatedAt, c.CreatedBy, c.UpdatedBy = now, now, by, by
	}
	if err := tx.Select(topicClassColumns).Create(&classes).Error; err != nil {
		return 0, wrap("复制 Topic 类", err)
	}
	return sizes[0], nil
}

// copyScript 只复制已保存的草稿，清空发布基线，按首次写入创建目标草稿。
func (r *ProductInitRepo) copyScript(ctx context.Context, tenantID, sourceID, productID uuid.UUID) (int64, error) {
	scripts := NewScriptRepo(r.d)
	d, err := scripts.GetDraft(ctx, tenantID, sourceID)
	if err != nil {
		return 0, err
	}
	if d.Revision == 1 {
		return 0, nil
	}
	if err := d.VerifySource(); err != nil {
		return 0, err
	}
	d.ProductID, d.BaseVersion, d.Revision = productID, 0, 1
	if _, err = scripts.SaveDraft(ctx, d); err != nil {
		return 0, err
	}
	return int64(len(d.Source)), nil
}
