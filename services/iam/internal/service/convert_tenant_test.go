package service

import (
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

var tenantTestNow = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)

// tenantTestView 返回一个已停用的普通租户视图。
func tenantTestView() *biz.TenantView {
	at := tenantTestNow.Add(time.Hour)
	return &biz.TenantView{
		Tenant: &biz.Tenant{
			ID: userTestTenant, Code: "acme", DisplayName: "Acme", State: biz.TenantDisabled, PlanCode: "standard",
			StorageTier: biz.StorageTierD365, FeatureOverrides: map[string]bool{"open_api": false}, Revision: 7,
			DisabledAt: &at, SessionsNotBefore: &at, CreatedAt: tenantTestNow, UpdatedAt: at,
		},
		Features: []string{},
	}
}

func TestTenantToProto(t *testing.T) {
	t.Parallel()
	v := tenantTestView()
	got := tenantToProto(v)
	want := &iamv1.Tenant{
		Name: "tenants/" + userTestTenant.String(), Code: "acme", DisplayName: "Acme",
		State: iamv1.Tenant_STATE_DISABLED, Plan: "plans/standard", StorageTier: iamv1.StorageTier_STORAGE_TIER_D365,
		FeatureOverrides: map[string]bool{"open_api": false}, Features: []string{},
		DisableTime: timestamppb.New(*v.Tenant.DisabledAt), CreateTime: timestamppb.New(tenantTestNow),
		UpdateTime: timestamppb.New(*v.Tenant.DisabledAt), Etag: `"7"`,
	}
	assert.True(t, proto.Equal(want, got), "%v", got)
	assert.Nil(t, got.GetInitialAdmin(), "从不输出初始管理员")

	got.FeatureOverrides["open_api"] = true
	assert.False(t, v.Tenant.FeatureOverrides["open_api"], "复制而不是共享 map")

	active := tenantTestView()
	active.Tenant.State, active.Tenant.DisabledAt, active.Tenant.IsPlatform = biz.TenantActive, nil, true
	got = tenantToProto(active)
	assert.Equal(t, iamv1.Tenant_STATE_ACTIVE, got.GetState())
	assert.Nil(t, got.GetDisableTime())
	assert.True(t, got.GetPlatform())

	codec := aip.NewCodec("审计值")
	RegisterTenantAudit(codec)
	m, err := codec.Encode(v)
	require.NoError(t, err)
	assert.Equal(t, "acme", m.(*iamv1.Tenant).GetCode())
}

func TestPlanToProto(t *testing.T) {
	t.Parallel()
	p := &biz.Plan{
		Code: "standard", Name: biz.I18nText{Zh: "标准版", En: "Standard"},
		Description: biz.I18nText{Zh: "描述", En: "desc"}, DefaultStorageTier: biz.StorageTierD90,
		Features: []string{"open_api"},
	}
	assert.True(t, proto.Equal(&iamv1.Plan{
		Name: "plans/standard", DisplayName: "标准版", Description: "描述",
		DefaultStorageTier: iamv1.StorageTier_STORAGE_TIER_D90, Features: []string{"open_api"},
	}, planToProto(p, "zh-CN")))
	en := planToProto(p, "en-US")
	assert.Equal(t, "Standard", en.GetDisplayName())
	assert.Equal(t, "desc", en.GetDescription())
}

func TestParseTenantNameAndPlanRef(t *testing.T) {
	t.Parallel()
	id, err := parseTenantName("tenants/" + userTestTenant.String())
	require.NoError(t, err)
	assert.Equal(t, userTestTenant, id)
	users := "users/" + userTestTenant.String()
	for name, want := range map[string]string{"tenants/bad": "bad", users: users, "": ""} {
		_, err := parseTenantName(name)
		require.ErrorIs(t, err, biz.ErrTenantNotFound, name)
		assert.Equal(t, want, errorx.From(err).Metadata()["tenant_id"], name)
	}

	code, err := parsePlanRef("plans/basic")
	require.NoError(t, err)
	assert.Equal(t, "basic", code)
	code, err = parsePlanRef("")
	require.NoError(t, err)
	assert.Empty(t, code, "空串由 biz 判定是否必填")
	for _, ref := range []string{"basic", "plans/", "tenants/basic"} {
		_, err := parsePlanRef(ref)
		assert.Contains(t, errorx.From(err).Metadata(), "field.tenant.plan", ref)
	}
}

func TestTenantCreateFromProto(t *testing.T) {
	t.Parallel()
	in := &iamv1.Tenant{
		Code: "acme", DisplayName: "Acme", Plan: "plans/standard", StorageTier: iamv1.StorageTier_STORAGE_TIER_D90,
		FeatureOverrides: map[string]bool{"oidc": true},
		InitialAdmin: &iamv1.Tenant_InitialAdmin{
			Username: "admin", DisplayName: "管理员", Password: "Str0ng-Secret!x", Email: "a@example.com",
		},
	}
	got, err := tenantCreateFromProto(in)
	require.NoError(t, err)
	assert.Equal(t, biz.TenantCreate{
		Code: "acme", DisplayName: "Acme", PlanCode: "standard", StorageTier: biz.StorageTierD90,
		FeatureOverrides: map[string]bool{"oidc": true},
		Admin: &biz.TenantAdmin{
			Username: "admin", DisplayName: "管理员", Password: "Str0ng-Secret!x", Email: "a@example.com",
		},
	}, got)

	in.InitialAdmin = nil
	_, err = tenantCreateFromProto(in)
	assert.Equal(t, "必填", errorx.From(err).Metadata()["field.tenant.initial_admin"])
	in.InitialAdmin, in.Plan = &iamv1.Tenant_InitialAdmin{}, "standard"
	_, err = tenantCreateFromProto(in)
	assert.Contains(t, errorx.From(err).Metadata(), "field.tenant.plan")
}

func TestTenantUpdateFromProto(t *testing.T) {
	t.Parallel()
	in := &iamv1.Tenant{DisplayName: "新名", Plan: "plans/basic", FeatureOverrides: map[string]bool{"open_api": true}}
	got, err := tenantUpdateFromProto(in, []string{"display_name"})
	require.NoError(t, err)
	assert.Equal(t, biz.TenantUpdate{DisplayName: tenantPtr("新名")}, got)

	got, err = tenantUpdateFromProto(in, tenantUpdatableFields)
	require.NoError(t, err)
	require.NotNil(t, got.PlanCode)
	assert.Equal(t, "basic", *got.PlanCode)
	require.NotNil(t, got.FeatureOverrides)
	assert.Equal(t, map[string]bool{"open_api": true}, *got.FeatureOverrides)

	got, err = tenantUpdateFromProto(&iamv1.Tenant{}, []string{"feature_overrides", "plan"})
	require.NoError(t, err)
	require.NotNil(t, got.FeatureOverrides, "掩码内为空表示清空覆盖")
	assert.Equal(t, map[string]bool{}, *got.FeatureOverrides)
	require.NotNil(t, got.PlanCode)
	assert.Empty(t, *got.PlanCode, "掩码内为空的套餐交给 biz 报必填")

	_, err = tenantUpdateFromProto(&iamv1.Tenant{Plan: "basic"}, []string{"plan"})
	assert.Contains(t, errorx.From(err).Metadata(), "field.tenant.plan")
}

// tenantPtr 返回值的指针。
func tenantPtr[T any](v T) *T { return &v }

func TestParseTenantFilter(t *testing.T) {
	t.Parallel()
	conds, err := parseTenantFilter(`state = STATE_ACTIVE AND plan = "plans/basic" AND code = "ac*" display_name = "A*"`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"},
		{Field: "plan", Op: listing.OpEq, Value: "basic"},
		{Field: "code", Op: listing.OpEq, Value: "ac", Prefix: true},
		{Field: "display_name", Op: listing.OpEq, Value: "A", Prefix: true},
	}, conds)
	for _, f := range []string{`plan = basic`, `plan = "plans/"`, `storage_tier = 1`, `plan = "plans/b*"`} {
		_, err := parseTenantFilter(f)
		assert.Contains(t, errorx.From(err).Metadata(), "field.filter", f)
	}
}

// TestTenantUpdateRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」（设计第 9.1 节）。
func TestTenantUpdateRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "tenants/" + uuid.NewString()
	for _, tc := range []struct {
		field  string
		tenant *iamv1.Tenant
	}{
		{"display_name", &iamv1.Tenant{Name: name, DisplayName: "新名"}},
		{"plan", &iamv1.Tenant{Name: name, Plan: "plans/basic"}},
		{"feature_overrides", &iamv1.Tenant{Name: name, FeatureOverrides: map[string]bool{"open_api": true}}},
		{"storage_tier", &iamv1.Tenant{Name: name, StorageTier: iamv1.StorageTier_STORAGE_TIER_D365}},
		{"quota_overrides", &iamv1.Tenant{Name: name, QuotaOverrides: map[string]int64{"devices_per_tenant": 5}}},
	} {
		req := &iamv1.UpdateTenantRequest{Tenant: tc.tenant, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{tc.field}}}
		require.NoError(t, v.Validate(req), tc.field)
		mask, err := aip.ResolveMask(req.GetUpdateMask(), req.GetTenant(), tenantUpdatableFields...)
		require.NoError(t, err)
		assert.Equal(t, []string{tc.field}, mask)
	}
	for _, path := range []string{"quotas", "code", "feature_overrides.open_api", "quota_overrides.devices_per_tenant"} {
		_, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{path}}, &iamv1.Tenant{}, tenantUpdatableFields...)
		assert.Contains(t, errorx.From(err).Metadata(), "field.update_mask", path)
	}
}
