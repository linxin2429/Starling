package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// tenantColumns 是租户读写共用的列（含 RETURNING）。
var tenantColumns = []string{
	"id", "code", "display_name", "state", "plan_code", "storage_tier", "feature_overrides", "is_platform",
	"disabled_at", "sessions_not_before", "tenant_epoch", "revision", "created_at", "updated_at",
	"created_by", "updated_by", "quota_overrides",
}

// tenantUniqueConstraints 是写入租户行时表示「编码或平台租户已被占用」的唯一约束。
var tenantUniqueConstraints = []string{"uk_tenant_code", "pk_tenant", "uk_tenant_is_platform"}

// tenantFilterColumns 是 ListTenants / CountTenants 的过滤白名单（PG-39）。
var tenantFilterColumns = map[string]db.FilterColumn{
	"state": {Name: "state", Kind: db.ColText, Values: map[string]string{
		"STATE_ACTIVE": string(biz.TenantActive), "STATE_DISABLED": string(biz.TenantDisabled),
	}},
	"plan":         {Name: "plan_code", Kind: db.ColText},
	"code":         {Name: "code", Kind: db.ColText},
	"display_name": {Name: "display_name", Kind: db.ColText},
}

// tenantOrderColumns 是 ListTenants 的排序白名单；code 按字节序排序，不受数据库默认排序规则影响。
var tenantOrderColumns = map[string]db.FilterColumn{
	"create_time": {Name: "created_at"},
	"code":        {Name: `code COLLATE "C"`},
}

// tenantDefaultOrder 是 ListTenants 的默认排序（create_time 降序）。
var tenantDefaultOrder = []listing.OrderField{{Field: "create_time", Desc: true}}

// TenantRepo 实现 biz.TenantRepo（tenant 平台级表与新租户的 tenant_setting）。
type TenantRepo struct{ d *Data }

var _ biz.TenantRepo = (*TenantRepo)(nil)

// NewTenantRepo 创建租户写仓储。
func NewTenantRepo(d *Data) *TenantRepo { return &TenantRepo{d: d} }

// encodeOverrides 将两类覆盖值编码为 JSON 对象，nil 写为 {}，以字符串写入避免被编码为 bytea。
func encodeOverrides[V bool | int64](m map[string]V) (string, error) {
	if m == nil {
		return "{}", nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return "", fmt.Errorf("编码租户覆盖值: %w", err)
	}
	return string(raw), nil
}

// tenantNotFound 返回租户不存在的错误。
func tenantNotFound(id uuid.UUID) error {
	return biz.ErrTenantNotFound.WithMetadata("tenant_id", id.String())
}

// InsertTenant 实现 biz.TenantRepo。
func (r *TenantRepo) InsertTenant(ctx context.Context, t *biz.Tenant) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	overrides, err := encodeOverrides(t.FeatureOverrides)
	if err != nil {
		return err
	}
	limits, err := encodeOverrides(t.QuotaOverrides)
	if err != nil {
		return err
	}
	actor := biz.CreatedBy(ctx)
	err = tx.Model(&tenantModel{}).Create(map[string]any{
		"id": t.ID, "code": t.Code, "display_name": t.DisplayName, "state": string(t.State), "plan_code": t.PlanCode,
		"storage_tier": t.StorageTier.String(), "feature_overrides": overrides, "is_platform": t.IsPlatform,
		"quota_overrides": limits,
		"revision":        t.Revision, "created_at": t.CreatedAt.UTC(), "updated_at": t.UpdatedAt.UTC(),
		"created_by": actor, "updated_by": actor,
	}).Error
	for _, c := range tenantUniqueConstraints {
		if db.IsUniqueViolation(err, c) {
			return biz.ErrTenantCodeDuplicated.WithMetadata("code", t.Code)
		}
	}
	return wrap("创建租户", err)
}

// InsertTenantSetting 实现 biz.TenantRepo。
func (r *TenantRepo) InsertTenantSetting(ctx context.Context, tenantID, settingID uuid.UUID,
	policy *biz.SecurityPolicy,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	raw, err := EncodePolicy(policy)
	if err != nil {
		return err
	}
	now, actor := r.d.now(), biz.CreatedBy(ctx)
	err = tx.Model(&tenantSettingModel{}).Create(map[string]any{
		"id": settingID, "tenant_id": tenantID, "catalog_version": 0, "security_policy": string(raw),
		"created_at": now, "updated_at": now, "created_by": actor, "updated_by": actor,
	}).Error
	return wrap("创建租户设置", err)
}

// LockTenantRow 实现 biz.TenantRepo。
func (r *TenantRepo) LockTenantRow(ctx context.Context, id uuid.UUID) (*biz.Tenant, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := NewVersionRepo(r.d).LockTenantSetting(ctx, id); err != nil {
		return nil, err
	}
	var row tenantModel
	err = tx.Select(tenantColumns).Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate}).
		Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, tenantNotFound(id)
	}
	if err != nil {
		return nil, wrap("锁定租户", err)
	}
	return tenantFromRow(ctx, &row)
}

// update 更新租户行的列并 revision + 1，返回更新后的租户（RETURNING 全部列）。op 为错误说明。
func (r *TenantRepo) update(ctx context.Context, id uuid.UUID, cols map[string]any, op string,
) (*biz.Tenant, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	cols["revision"] = gorm.Expr("revision + 1")
	cols["updated_at"] = r.d.now()
	cols["updated_by"] = biz.CreatedBy(ctx)
	var row tenantModel
	res := tx.Model(&row).Clauses(returning(tenantColumns...)).Where("id = ?", id).Updates(cols)
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, tenantNotFound(id)
	}
	return tenantFromRow(ctx, &row)
}

// UpdateTenant 实现 biz.TenantRepo。
func (r *TenantRepo) UpdateTenant(ctx context.Context, id uuid.UUID, patch biz.TenantPatch) (*biz.Tenant, error) {
	cols := map[string]any{}
	if patch.DisplayName != nil {
		cols["display_name"] = *patch.DisplayName
	}
	if patch.PlanCode != nil {
		cols["plan_code"] = *patch.PlanCode
	}
	if patch.StorageTier != nil {
		cols["storage_tier"] = patch.StorageTier.String()
	}
	if patch.QuotaOverrides != nil {
		overrides, err := encodeOverrides(*patch.QuotaOverrides)
		if err != nil {
			return nil, err
		}
		// 只替换当前版本认识的键，滚动升级期间保留新版本写入的键。
		cols["quota_overrides"] = gorm.Expr(
			"(quota_overrides - ?::text[]) || ?::jsonb", db.Array(quota.Keys()), overrides,
		)
	}
	if patch.FeatureOverrides != nil {
		overrides, err := encodeOverrides(*patch.FeatureOverrides)
		if err != nil {
			return nil, err
		}
		cols["feature_overrides"] = overrides
	}
	return r.update(ctx, id, cols, "更新租户")
}

// MarkTenantDisabled 实现 biz.TenantRepo。
func (r *TenantRepo) MarkTenantDisabled(ctx context.Context, id uuid.UUID, at time.Time) (*biz.Tenant, error) {
	at = at.UTC()
	return r.update(ctx, id, map[string]any{
		"state": string(biz.TenantDisabled), "disabled_at": at, "sessions_not_before": at,
		"tenant_epoch": gorm.Expr("tenant_epoch + 1"),
	}, "停用租户")
}

// MarkTenantEnabled 实现 biz.TenantRepo。
func (r *TenantRepo) MarkTenantEnabled(ctx context.Context, id uuid.UUID) (*biz.Tenant, error) {
	return r.update(ctx, id, map[string]any{"state": string(biz.TenantActive), "disabled_at": nil}, "启用租户")
}

// filteredTenants 返回按 filter 过滤的租户查询。
func filteredTenants(tx *gorm.DB, filter []listing.FilterCondition) (*gorm.DB, error) {
	return db.ApplyFilter(tx.Model(&tenantModel{}), filter, tenantFilterColumns)
}

// ListTenants 实现 biz.TenantRepo。
func (r *TenantRepo) ListTenants(ctx context.Context, q listing.Query) ([]*biz.Tenant, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	query, err := filteredTenants(tx, q.Filter)
	if err != nil {
		return nil, err
	}
	query, err = db.ApplyOrder(query, q.OrderBy, tenantOrderColumns, tenantDefaultOrder, "id")
	if err != nil {
		return nil, err
	}
	var rows []tenantModel
	if err := db.ApplyPage(query.Select(tenantColumns), q.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出租户", err)
	}
	out := make([]*biz.Tenant, len(rows))
	for i := range rows {
		if out[i], err = tenantFromRow(ctx, &rows[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// CountTenants 实现 biz.TenantRepo。
func (r *TenantRepo) CountTenants(ctx context.Context, filter []listing.FilterCondition) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	query, err := filteredTenants(tx, filter)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := query.Count(&n).Error; err != nil {
		return 0, wrap("统计租户", err)
	}
	return n, nil
}

// ListTenantStates 实现 biz.TenantRepo（事务内外均可调用）。
func (r *TenantRepo) ListTenantStates(ctx context.Context, after uuid.UUID, limit int,
) ([]biz.TenantStateRow, error) {
	var rows []tenantModel
	err := r.d.conn(ctx).Select("id", "state", "storage_tier", "revision", "tenant_epoch").
		Where("id > ?", after).Order("id").
		Limit(min(limit, maxListLimit)).Find(&rows).Error
	if err != nil {
		return nil, wrap("列出租户状态", err)
	}
	out := make([]biz.TenantStateRow, len(rows))
	for i := range rows {
		row := &rows[i]
		tier, ok := biz.ParseStorageTier(row.StorageTier)
		if !ok {
			return nil, fmt.Errorf("租户 %s 的存储档位 %q 非法", row.ID, row.StorageTier)
		}
		out[i] = biz.TenantStateRow{
			ID: row.ID, State: biz.TenantState(row.State), StorageTier: tier,
			Revision: row.Revision, TenantEpoch: row.TenantEpoch,
		}
	}
	return out, nil
}
