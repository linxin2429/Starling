package data

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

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
	err := r.d.conn(ctx).Where("id = ?", id).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", id.String())
	}
	if err != nil {
		return nil, wrap("读取租户", err)
	}
	return tenantFromRow(&row)
}

// GetTenantByCode 实现 biz.TenantReader。
func (r *TenantReader) GetTenantByCode(ctx context.Context, code string) (*biz.Tenant, error) {
	var row tenantModel
	err := r.d.conn(ctx).Where("code = ?", code).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrTenantNotFound
	}
	if err != nil {
		return nil, wrap("按编码读取租户", err)
	}
	return tenantFromRow(&row)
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

func tenantFromRow(row *tenantModel) (*biz.Tenant, error) {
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
	return &biz.Tenant{
		ID: row.ID, Code: row.Code, DisplayName: row.DisplayName, State: biz.TenantState(row.State),
		PlanCode: row.PlanCode, StorageTier: tier, FeatureOverrides: overrides, IsPlatform: row.IsPlatform,
		DisabledAt: row.DisabledAt, SessionsNotBefore: row.SessionsNotBefore,
		Revision: row.Revision, TenantEpoch: row.TenantEpoch,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}, nil
}
