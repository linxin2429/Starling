//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

func TestTenantQuotaWiring(t *testing.T) {
	signers := make(map[string]signer)
	e := startServerWith(t, func(cfg *conf.Config) {
		for _, name := range []string{"product", "connector", "processor", "rule", "command", "ota", "pki"} {
			s := newSigner(t, name, []string{"service"}, authn.AudienceInternalIAM)
			cfg.PrincipalToken.Keys[s.key.ID] = s.kcfg
			signers[name] = s
		}
	})
	signers["data"] = e.data
	x := newTenantITEnv(t, e)
	op := x.operator(t)
	create := tenantITCreateReq("quota", "standard")
	create.Tenant.QuotaOverrides = map[string]int64{quota.RulesPerTenant: 11, quota.AppsPerTenant: 50}
	tenant, err := x.tenants.CreateTenant(op, create)
	require.NoError(t, err)
	id := uuid.MustParse(tenant.GetName()[len("tenants/"):])
	require.Equal(t, map[string]int64{quota.RulesPerTenant: 11}, tenant.GetQuotaOverrides())
	require.Equal(t, int64(11), tenant.GetQuotas()[quota.RulesPerTenant])
	plan, err := x.tenants.GetPlan(op, &iamv1.GetPlanRequest{Name: tenant.GetPlan()})
	require.NoError(t, err)
	require.NoError(t, quota.ValidatePlan(plan.GetQuotas()))
	require.Equal(t, int64(1000), plan.GetQuotas()[quota.RulesPerTenant])
	epoch := func() int64 {
		return x.count(t, id, "SELECT grant_epoch FROM tenant_setting WHERE tenant_id = ?", id)
	}
	before := epoch()
	change := &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{
			Name: tenant.GetName(), Etag: tenant.GetEtag(),
			QuotaOverrides: map[string]int64{quota.RulesPerTenant: 12},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"quota_overrides"}},
	}
	unauthorized := x.user(t, func(p *principal.Principal) {
		p.TenantID, p.Roles = x.normal.String(), []string{"tenant_ops"}
	})
	_, err = x.tenants.UpdateTenant(unauthorized, change)
	require.Equal(t, errorx.CodePermissionDenied, userITCode(err))
	updated, err := x.tenants.UpdateTenant(op, change)
	require.NoError(t, err)
	require.Equal(t, `"2"`, updated.GetEtag())
	require.Equal(t, before, epoch())
	require.Empty(t, x.domainEvents(t, id, "dom.iam.permission.changed"))
	_, err = x.tenants.UpdateTenant(op, change)
	require.Equal(t, errorx.ReasonConflict, userITReason(err))
	evs := x.domainEvents(t, id, "dom.iam.tenant.updated")
	require.Len(t, evs, 1)
	require.Equal(t, int64(2), evs[0].GetAggregateVersion())
	var payload iamv1.TenantUpdatedPayload
	require.NoError(t, evs[0].GetPayload().UnmarshalTo(&payload))
	require.Equal(t, []string{"quota_overrides"}, payload.GetChangedFields())
	audit := x.audits(t, id)["audit.iam.tenant.updated"]
	require.NotNil(t, audit)
	require.Equal(t, map[string]any{quota.RulesPerTenant: "11"}, audit.GetOldValue().AsMap()["quotas"])
	require.Equal(t, map[string]any{quota.RulesPerTenant: "12"}, audit.GetNewValue().AsMap()["quotas"])
	require.Equal(t, map[string]any{quota.RulesPerTenant: "12"}, audit.GetNewValue().AsMap()["quota_overrides"])

	x.checkBatchQuotas(t, id, updated, signers)
	x.checkQuotaPlanAndTier(t, id, updated)
	require.Equal(t, before+1, epoch())
}

func (x *tenantITEnv) checkBatchQuotas(t *testing.T, id uuid.UUID, tenant *iamv1.Tenant, signers map[string]signer) {
	t.Helper()
	e := x.e
	disabled := e.db.CreateTenant(t, testutil.TenantSpec{State: "disabled"})
	req := &iamv1.BatchGetTenantQuotasRequest{
		TenantIds: []string{id.String(), disabled.String(), biz.PlatformTenantID.String(), uuid.NewString()},
	}
	for _, ctx := range []context.Context{x.service(t, e.apigw, "apigw"), x.service(t, e.rogue, "rogue"), x.operator(t)} {
		_, err := x.internal.BatchGetTenantQuotas(ctx, req)
		require.Equal(t, errorx.CodePermissionDenied, userITCode(err))
	}
	got, err := x.internal.BatchGetTenantQuotas(x.service(t, e.device, "device"), req)
	require.NoError(t, err)
	byID := make(map[string]*iamv1.TenantQuota)
	for _, item := range got.GetQuotas() {
		require.NoError(t, quota.ValidatePlan(item.GetQuotas()))
		byID[item.GetTenantId()] = item
	}
	require.Len(t, got.GetQuotas(), 3)
	require.Equal(t, "plans/basic", byID[disabled.String()].GetPlan())
	require.Equal(t, "plans/platform", byID[biz.PlatformTenantID.String()].GetPlan())
	require.Equal(t, tenant.GetPlan(), byID[id.String()].GetPlan())
	require.Equal(t, tenant.GetQuotas(), byID[id.String()].GetQuotas())
	require.Equal(t, int64(2), byID[id.String()].GetRevision())
	// 有验签公钥不代表已获批查配额的权限，按各执行方首次接入的任务放行。
	for name, s := range signers {
		resp, err := x.internal.BatchGetTenantQuotas(x.service(t, s, name), req)
		if name == "rule" {
			require.NoError(t, err)
			require.Len(t, resp.GetQuotas(), 3)
			continue
		}
		require.Equal(t, errorx.CodePermissionDenied, userITCode(err), name)
	}
}

func (x *tenantITEnv) checkQuotaPlanAndTier(t *testing.T, id uuid.UUID, tenant *iamv1.Tenant) {
	t.Helper()
	op := x.operator(t)
	up, err := x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: tenant.GetName(), Plan: "plans/enterprise"},
	})
	require.NoError(t, err)
	require.Equal(t, tenant.GetQuotaOverrides(), up.GetQuotaOverrides())
	require.Equal(t, tenant.GetStorageTier(), up.GetStorageTier())
	require.Equal(t, int64(12), up.GetQuotas()[quota.RulesPerTenant])
	require.Equal(t, int64(100), up.GetQuotas()[quota.SubscriptionsPerTenant])
	down, err := x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant:     &iamv1.Tenant{Name: tenant.GetName(), StorageTier: iamv1.StorageTier_STORAGE_TIER_D30},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"quota_overrides", "storage_tier"}},
	})
	require.NoError(t, err)
	require.Empty(t, down.GetQuotaOverrides())
	require.Equal(t, int64(5000), down.GetQuotas()[quota.RulesPerTenant])
	require.Equal(t, iamv1.StorageTier_STORAGE_TIER_D30, down.GetStorageTier())
	require.Len(t, x.domainEvents(t, id, "dom.iam.permission.changed"), 1)
	evs := x.domainEvents(t, id, "dom.iam.tenant.updated")
	require.Len(t, evs, 3)
	changed := make(map[int64][]string)
	for _, event := range evs {
		var payload iamv1.TenantUpdatedPayload
		require.NoError(t, event.GetPayload().UnmarshalTo(&payload))
		changed[event.GetAggregateVersion()] = payload.GetChangedFields()
	}
	require.Equal(t, map[int64][]string{
		2: {"quota_overrides"}, 3: {"plan"}, 4: {"quota_overrides", "storage_tier"},
	}, changed)
	states, err := x.internal.ListTenantStates(x.service(t, x.e.data, "data"), &iamv1.ListTenantStatesRequest{})
	require.NoError(t, err)
	for _, item := range states.GetTenantStates() {
		if item.GetTenantId() == id.String() {
			require.Equal(t, down.GetStorageTier(), item.GetStorageTier())
			require.Equal(t, int64(4), item.GetAggregateVersion())
			return
		}
	}
	t.Fatal("缺少已换档租户")
}
