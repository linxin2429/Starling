package data

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// TenantReader 实现 biz.TenantReader（tenant 为平台级表，可在事务内外读取）。
type TenantReader struct{ d *Data }

var _ biz.TenantReader = (*TenantReader)(nil)

// NewTenantReader 创建 tenant 只读仓储。
func NewTenantReader(d *Data) *TenantReader { return &TenantReader{d: d} }

// GetTenant 实现 biz.TenantReader。
func (r *TenantReader) GetTenant(ctx context.Context, id uuid.UUID) (*biz.Tenant, error) {
	var row tenantModel
	err := r.d.conn(ctx).Select(tenantColumns).Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", id.String())
	}
	if err != nil {
		return nil, wrap("读取租户", err)
	}
	return tenantFromRow(ctx, &row)
}

// GetTenantByCode 实现 biz.TenantReader。
func (r *TenantReader) GetTenantByCode(ctx context.Context, code string) (*biz.Tenant, error) {
	var row tenantModel
	err := r.d.conn(ctx).Select(tenantColumns).Where("code = ?", code).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrTenantNotFound
	}
	if err != nil {
		return nil, wrap("按编码读取租户", err)
	}
	return tenantFromRow(ctx, &row)
}

// ListTenantIDs 实现 biz.TenantReader。
func (r *TenantReader) ListTenantIDs(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.d.conn(ctx).Model(&tenantModel{}).Where("id > ?", after).Order("id").Limit(min(limit, maxListLimit)).
		Pluck("id", &ids).Error
	if err != nil {
		return nil, wrap("遍历租户", err)
	}
	return ids, nil
}

func tenantFromRow(ctx context.Context, row *tenantModel) (*biz.Tenant, error) {
	tier, ok := biz.ParseStorageTier(row.StorageTier)
	if !ok {
		return nil, fmt.Errorf("租户 %s 的存储档位 %q 非法", row.ID, row.StorageTier)
	}
	overrides := map[string]bool{}
	if len(row.FeatureOverrides) > 0 {
		if err := json.Unmarshal(row.FeatureOverrides, &overrides); err != nil {
			return nil, fmt.Errorf("解析租户 %s 的功能覆盖: %w", row.ID, err)
		}
	}
	limits, err := readQuotaOverrides(ctx, row)
	if err != nil {
		return nil, err
	}
	return &biz.Tenant{
		ID: row.ID, Code: row.Code, DisplayName: row.DisplayName, State: biz.TenantState(row.State),
		PlanCode: row.PlanCode, StorageTier: tier, FeatureOverrides: overrides, IsPlatform: row.IsPlatform,
		QuotaOverrides: limits,
		DisabledAt:     row.DisabledAt, SessionsNotBefore: row.SessionsNotBefore,
		Revision: row.Revision, TenantEpoch: row.TenantEpoch,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}, nil
}

// BatchQuotaInputs 一次主库查询取得同一快照的全部限额输入。
func (r *TenantRepo) BatchQuotaInputs(ctx context.Context, ids []uuid.UUID) ([]biz.TenantQuotaInput, error) {
	var rows []tenantModel
	err := r.d.conn(ctx).Select("id", "plan_code", "revision", "quota_overrides").
		Where("id = ANY(?::uuid[])", db.Array(ids)).Find(&rows).Error
	if err != nil {
		return nil, wrap("批量读取租户配额", err)
	}
	out := make([]biz.TenantQuotaInput, len(rows))
	for i := range rows {
		row := &rows[i]
		limits, err := readQuotaOverrides(ctx, row)
		if err != nil {
			return nil, err
		}
		out[i] = biz.TenantQuotaInput{
			ID: row.ID, PlanCode: row.PlanCode, Revision: row.Revision, QuotaOverrides: limits,
		}
	}
	return out, nil
}

func readQuotaOverrides(ctx context.Context, row *tenantModel) (map[string]int64, error) {
	if len(row.QuotaOverrides) == 0 || string(row.QuotaOverrides) == "{}" {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(row.QuotaOverrides, &fields); err != nil {
		return nil, fmt.Errorf("解析租户 %s 的配额覆盖: %w", row.ID, err)
	}
	limits := make(map[string]int64, len(fields))
	keys := quota.Keys()
	for key, raw := range fields {
		if !slices.Contains(keys, key) {
			log.From(ctx).WarnContext(ctx, "忽略本版本未知的配额键",
				slog.String("tenant_id", row.ID.String()), slog.String("key", key))
			continue
		}
		var value int64
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, fmt.Errorf("解析租户 %s 的配额 %s: %w", row.ID, key, err)
		}
		if err := quota.Validate(key, value); err != nil {
			return nil, errorx.Internal(errorx.ReasonInternal, "租户配额越界").WithCause(err)
		}
		limits[key] = value
	}
	return limits, nil
}
