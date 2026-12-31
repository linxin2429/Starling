package service

import (
	"maps"
	"slices"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 资源名前缀。
const (
	tenantNamePrefix = "tenants/"
	planNamePrefix   = "plans/"
)

// 两类覆盖值均只允许整体替换。
var tenantUpdatableFields = []string{"display_name", "plan", "feature_overrides", "quota_overrides", "storage_tier"}

// tenantFilterFields 是 ListTenants 的可过滤字段（proto 方法注释）。
var tenantFilterFields = map[string]listing.FilterField{
	"state":        {},
	"plan":         {},
	"code":         {Prefix: true},
	"display_name": {Prefix: true},
}

// tenantOrderFields 是 ListTenants 的可排序字段。
var tenantOrderFields = []string{"create_time", "code"}

// tenantStates 是租户状态的领域值与 API 枚举的对应。
var tenantStates = map[biz.TenantState]iamv1.Tenant_State{
	biz.TenantActive:   iamv1.Tenant_STATE_ACTIVE,
	biz.TenantDisabled: iamv1.Tenant_STATE_DISABLED,
}

// storageTiers 是存储档位的领域值与 API 枚举的对应（数值相同）。
var storageTiers = map[biz.StorageTier]iamv1.StorageTier{
	biz.StorageTierD30:   iamv1.StorageTier_STORAGE_TIER_D30,
	biz.StorageTierD90:   iamv1.StorageTier_STORAGE_TIER_D90,
	biz.StorageTierD365:  iamv1.StorageTier_STORAGE_TIER_D365,
	biz.StorageTierD1095: iamv1.StorageTier_STORAGE_TIER_D1095,
}

// RegisterTenantAudit 注册租户审计值（*biz.TenantView）的编码。
func RegisterTenantAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.TenantView) (proto.Message, error) { return tenantToProto(v), nil })
}

// tenantToProto 把租户转换为 API 表示（从不输出 initial_admin）。
func tenantToProto(v *biz.TenantView) *iamv1.Tenant {
	t := v.Tenant
	out := &iamv1.Tenant{
		Name: tenantNamePrefix + t.ID.String(), Code: t.Code, DisplayName: t.DisplayName, State: tenantStates[t.State],
		Plan: planNamePrefix + t.PlanCode, StorageTier: storageTiers[t.StorageTier],
		FeatureOverrides: maps.Clone(t.FeatureOverrides), Features: slices.Clone(v.Features), Platform: t.IsPlatform,
		QuotaOverrides: maps.Clone(t.QuotaOverrides), Quotas: maps.Clone(v.Quotas),
		CreateTime: timestamppb.New(t.CreatedAt), UpdateTime: timestamppb.New(t.UpdatedAt), Etag: aip.Etag(t.Revision),
	}
	if t.DisabledAt != nil {
		out.DisableTime = timestamppb.New(*t.DisabledAt)
	}
	return out
}

// planToProto 把套餐转换为 API 表示；显示名与描述按语言 lang 取中文或英文。
func planToProto(p *biz.Plan, lang string) *iamv1.Plan {
	return &iamv1.Plan{
		Name: planNamePrefix + p.Code, DisplayName: p.Name.In(lang), Description: p.Description.In(lang),
		DefaultStorageTier: storageTiers[p.DefaultStorageTier], Features: slices.Clone(p.Features),
		Quotas: maps.Clone(p.Quotas),
	}
}

// parseTenantName 解析租户资源名；格式非法时按「不存在」处理（metadata tenant_id 为资源名的 ID 部分）。
func parseTenantName(name string) (uuid.UUID, error) {
	raw := strings.TrimPrefix(name, tenantNamePrefix)
	id, err := uuid.Parse(raw)
	if err != nil || !strings.HasPrefix(name, tenantNamePrefix) {
		return uuid.Nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", raw)
	}
	return id, nil
}

// parsePlanRef 解析租户的套餐引用 tenant.plan（plans/{code}），返回套餐编码；空串返回空串（是否必填由 biz 判定），
// 格式非法返回字段错误。
func parsePlanRef(ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	code, ok := strings.CutPrefix(ref, planNamePrefix)
	if !ok || code == "" {
		return "", biz.InvalidField("tenant.plan", "须为套餐资源名 plans/{plan}")
	}
	return code, nil
}

// tenantCreateFromProto 转换 CreateTenant 的输入；initial_admin 必填。
func tenantCreateFromProto(t *iamv1.Tenant) (biz.TenantCreate, error) {
	admin := t.GetInitialAdmin()
	if admin == nil {
		return biz.TenantCreate{}, biz.InvalidField("tenant.initial_admin", "必填")
	}
	plan, err := parsePlanRef(t.GetPlan())
	if err != nil {
		return biz.TenantCreate{}, err
	}
	return biz.TenantCreate{
		Code: t.GetCode(), DisplayName: t.GetDisplayName(), PlanCode: plan,
		StorageTier: biz.StorageTier(t.GetStorageTier()), FeatureOverrides: maps.Clone(t.GetFeatureOverrides()),
		QuotaOverrides: maps.Clone(t.GetQuotaOverrides()),
		Admin: &biz.TenantAdmin{
			Username: admin.GetUsername(), DisplayName: admin.GetDisplayName(), Password: admin.GetPassword(),
			Email: admin.GetEmail(),
		},
	}, nil
}

// tenantUpdateFromProto 按规范化后的掩码转换 UpdateTenant 的可更新字段（ID 与期望版本由调用方填写）。
func tenantUpdateFromProto(t *iamv1.Tenant, mask []string) (biz.TenantUpdate, error) {
	var out biz.TenantUpdate
	if aip.MaskHas(mask, "display_name") {
		name := t.GetDisplayName()
		out.DisplayName = &name
	}
	if aip.MaskHas(mask, "plan") {
		plan, err := parsePlanRef(t.GetPlan())
		if err != nil {
			return biz.TenantUpdate{}, err
		}
		out.PlanCode = &plan
	}
	if aip.MaskHas(mask, "feature_overrides") {
		overrides := maps.Clone(t.GetFeatureOverrides())
		if overrides == nil {
			overrides = map[string]bool{}
		}
		out.FeatureOverrides = &overrides
	}
	if aip.MaskHas(mask, "quota_overrides") {
		overrides := maps.Clone(t.GetQuotaOverrides())
		out.QuotaOverrides = &overrides
	}
	if aip.MaskHas(mask, "storage_tier") {
		tier := biz.StorageTier(t.GetStorageTier())
		out.StorageTier = &tier
	}
	return out, nil
}

// parseTenantFilter 解析 ListTenants 的过滤条件：plan 的取值为套餐资源名，转换为套餐编码。
func parseTenantFilter(s string) ([]listing.FilterCondition, error) {
	conds, err := listing.ParseFilter(s, tenantFilterFields)
	if err != nil {
		return nil, err
	}
	for i := range conds {
		if conds[i].Field != "plan" {
			continue
		}
		code, ok := strings.CutPrefix(conds[i].Value, planNamePrefix)
		if !ok || code == "" {
			return nil, listing.InvalidFilter("plan 的值须为套餐资源名 plans/{plan}")
		}
		conds[i].Value = code
	}
	return conds, nil
}
