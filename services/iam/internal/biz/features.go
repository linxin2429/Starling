package biz

import (
	"context"
	"maps"
	"slices"

	"github.com/google/uuid"
)

// FeatureOpenAPI 是开放平台（应用与 AK/SK）功能编码。
const FeatureOpenAPI = "open_api"

// EffectiveFeatures 按套餐默认值和租户覆盖计算生效功能，忽略目录中已移除的编码，结果按编码排序。
func EffectiveFeatures(cat *Catalog, planCode string, overrides map[string]bool) []string {
	on := map[string]bool{}
	if plan := cat.planIdx[planCode]; plan != nil {
		for _, f := range plan.Features {
			on[f] = true
		}
	}
	maps.Copy(on, overrides)
	out := make([]string, 0, len(on))
	for f, enabled := range on {
		if _, ok := cat.Feature(f); !enabled || !ok {
			continue
		}
		out = append(out, f)
	}
	slices.Sort(out)
	return out
}

// FeatureGate 判定租户是否开通了某项功能（T1 共享端口）。
type FeatureGate struct {
	catalog *Catalog
	tenants TenantReader
}

// NewFeatureGate 创建租户功能判定。
func NewFeatureGate(cat *Catalog, tenants TenantReader) *FeatureGate {
	return &FeatureGate{catalog: cat, tenants: tenants}
}

// TenantFeatures 返回租户生效的功能。
func (g *FeatureGate) TenantFeatures(t *Tenant) []string {
	return EffectiveFeatures(g.catalog, t.PlanCode, t.FeatureOverrides)
}

// Enabled 判断租户是否开通了功能。
func (g *FeatureGate) Enabled(ctx context.Context, tenantID uuid.UUID, feature string) (bool, error) {
	t, err := g.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return slices.Contains(g.TenantFeatures(t), feature), nil
}

// Require 在租户未开通功能时返回 ErrFeatureNotEnabled（metadata feature）。
func (g *FeatureGate) Require(ctx context.Context, tenantID uuid.UUID, feature string) error {
	ok, err := g.Enabled(ctx, tenantID, feature)
	if err != nil {
		return err
	}
	if !ok {
		return ErrFeatureNotEnabled.WithMetadata("feature", feature)
	}
	return nil
}
