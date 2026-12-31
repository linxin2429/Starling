package biz

import (
	"context"
	"maps"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
)

// TenantQuotaInput 是主库中同一修订下计算配额所需的列。
type TenantQuotaInput struct {
	ID             uuid.UUID
	PlanCode       string
	Revision       int64
	QuotaOverrides map[string]int64
}

// TenantQuota 是可供其他服务缓存的完整限额快照。
type TenantQuota struct {
	ID       uuid.UUID
	PlanCode string
	Revision int64
	Quotas   map[string]int64
}

// EffectiveQuotas 合并已校验的套餐与覆盖值，不返回目录或调用方持有的映射。
func EffectiveQuotas(plan Plan, overrides map[string]int64) map[string]int64 {
	out := maps.Clone(plan.Quotas)
	maps.Copy(out, overrides)
	return out
}

func (uc *TenantUsecase) effectiveQuotas(code string, overrides map[string]int64) (map[string]int64, error) {
	p := uc.d.Catalog.planIdx[code]
	if p == nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "租户引用了目录中不存在的套餐")
	}
	return EffectiveQuotas(*p, overrides), nil
}

// BatchGetTenantQuotas 由内部调用白名单授权，不区分租户的启停状态。
func (uc *TenantUsecase) BatchGetTenantQuotas(ctx context.Context, ids []uuid.UUID) ([]TenantQuota, error) {
	if len(ids) == 0 || len(ids) > 100 {
		return nil, InvalidField("tenant_ids", "须提供 1 至 100 个租户 ID")
	}
	rows, err := uc.d.Repo.BatchQuotaInputs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]TenantQuota, len(rows))
	for i, row := range rows {
		limits, err := uc.effectiveQuotas(row.PlanCode, row.QuotaOverrides)
		if err != nil {
			return nil, err
		}
		out[i] = TenantQuota{ID: row.ID, PlanCode: row.PlanCode, Revision: row.Revision, Quotas: limits}
	}
	return out, nil
}

// normalizeQuotas 只在显式提交覆盖值时去掉与目标套餐相同的键，单独换套餐不重写已有覆盖。
func normalizeQuotas(plan Plan, input map[string]int64) (map[string]int64, error) {
	var out map[string]int64
	for key, v := range input {
		if err := quota.Validate(key, v); err != nil {
			return nil, InvalidField("tenant.quota_overrides", "配额键未知或限额越界")
		}
		if plan.Quotas[key] == v {
			continue
		}
		if out == nil {
			out = make(map[string]int64, len(input))
		}
		out[key] = v
	}
	return out, nil
}

// quotaAuditView 只记录有变化的覆盖和有效值，保留 API 返回的完整快照。
func quotaAuditView(v, other *TenantView) *TenantView {
	out := *v
	out.Quotas = quotaDifference(v.Quotas, other.Quotas)
	if len(v.Tenant.QuotaOverrides) != 0 {
		out.Tenant = v.Tenant.Clone()
		out.Tenant.QuotaOverrides = quotaDifference(v.Tenant.QuotaOverrides, other.Tenant.QuotaOverrides)
	}
	return &out
}

func quotaDifference(values, other map[string]int64) map[string]int64 {
	diff := maps.Clone(values)
	maps.DeleteFunc(diff, func(k string, v int64) bool { return other[k] == v })
	return diff
}
