package biz

import (
	"context"
	"slices"

	"github.com/google/uuid"
)

// FeatureOpenAPI 是开放平台（应用与 AK/SK）功能编码。
const FeatureOpenAPI = "open_api"

// EffectiveFeatures 计算租户生效的功能（设计第 9.5 节）：套餐默认功能叠加租户覆盖；预留功能（P4）只有在平台级开关
// switches 打开时才可能生效；目录中不存在的功能编码被忽略。结果按编码排序。
func EffectiveFeatures(cat *Catalog, planCode string, overrides, switches map[string]bool) []string {
	on := map[string]bool{}
	if plan, ok := cat.Plan(planCode); ok {
		for _, f := range plan.Features {
			on[f] = true
		}
	}
	for f, enabled := range overrides {
		on[f] = enabled
	}
	out := make([]string, 0, len(on))
	for f, enabled := range on {
		feat, ok := cat.Feature(f)
		if !enabled || !ok || feat.Reserved && !switches[f] {
			continue
		}
		out = append(out, f)
	}
	slices.Sort(out)
	return out
}

// FeatureGate 判定租户是否开通了某项功能（T1 共享端口）。
type FeatureGate struct {
	catalog  *Catalog
	tenants  TenantReader
	switches map[string]bool
}

// NewFeatureGate 创建功能判定；switches 为平台级功能开关（配置 features）。
func NewFeatureGate(cat *Catalog, tenants TenantReader, switches map[string]bool) *FeatureGate {
	return &FeatureGate{catalog: cat, tenants: tenants, switches: switches}
}

// TenantFeatures 返回租户生效的功能。
func (g *FeatureGate) TenantFeatures(t *Tenant) []string {
	return EffectiveFeatures(g.catalog, t.PlanCode, t.FeatureOverrides, g.switches)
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
