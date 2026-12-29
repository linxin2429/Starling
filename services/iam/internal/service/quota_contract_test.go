package service

import (
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

// TestQuotaOverridesContract 验证单字段 PATCH 可替换或清空覆盖值，且不会写入非法的套餐键或越界限额。
func TestQuotaOverridesContract(t *testing.T) {
	t.Parallel()
	const tenant = "tenants/019ba570-0000-7000-8000-000000000001"
	const maxLimit = 1_000_000_000_000_000
	for _, tc := range []struct {
		name      string
		overrides map[string]int64
		valid     bool
	}{
		{"clear", nil, true},
		{"bounds", map[string]int64{"devices_per_tenant": 1, "sub_devices_per_gateway": 1500, "uplink_messages_per_day": maxLimit}, true},
		{"unknown", map[string]int64{"unknown_per_tenant": 1}, false},
		{"fixed_dashboard_limit", map[string]int64{"dashboards_per_tenant": 1}, false},
		{"zero", map[string]int64{"devices_per_tenant": 0}, false},
		{"negative", map[string]int64{"products_per_tenant": -1}, false},
		{"overflow", map[string]int64{"uplink_messages_per_day": maxLimit + 1}, false},
		{"gateway_cap", map[string]int64{"sub_devices_per_gateway": 1501}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := protovalidate.Validate(&iamv1.UpdateTenantRequest{
				Tenant:     &iamv1.Tenant{Name: tenant, QuotaOverrides: tc.overrides},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"quota_overrides"}},
			})
			if tc.valid {
				require.NoError(t, err)
				return
			}
			var violation *protovalidate.ValidationError
			require.ErrorAs(t, err, &violation)
		})
	}
	require.NoError(t, protovalidate.Validate(&iamv1.UpdateTenantRequest{
		Tenant:     &iamv1.Tenant{Name: tenant, StorageTier: iamv1.StorageTier_STORAGE_TIER_D365},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"storage_tier"}},
	}))
}

// TestTenantQuotaSnapshotContract 对照套餐目录核对完整限额快照和租户覆盖的可用键。
func TestTenantQuotaSnapshotContract(t *testing.T) {
	t.Parallel()
	keys := []string{
		"devices_per_tenant", "auto_registered_devices_per_product", "sub_devices_per_gateway",
		"products_per_tenant", "tsl_bytes_per_tenant", "rules_per_tenant", "subscriptions_per_tenant",
		"file_storage_bytes_per_tenant", "firmware_storage_bytes_per_tenant", "queued_commands_per_tenant",
		"online_connections_per_tenant", "uplink_messages_per_day", "active_jobs_per_tenant",
		"continuous_jobs_per_tenant", "tenant_cas_per_tenant", "users_per_tenant", "apps_per_tenant",
	}
	quotas := make(map[string]int64, len(keys))
	for _, key := range keys {
		quotas[key] = 1
	}
	require.NoError(t, protovalidate.Validate(&iamv1.Tenant{QuotaOverrides: quotas}))
	snapshot := &iamv1.TenantQuota{
		TenantId: "019ba570-0000-7000-8000-000000000001", Plan: "plans/standard",
		Quotas: quotas, Revision: 1,
	}
	response := &iamv1.BatchGetTenantQuotasResponse{Quotas: []*iamv1.TenantQuota{snapshot}}
	require.NoError(t, protovalidate.Validate(response))
	snapshot.Revision = 0
	require.Error(t, protovalidate.Validate(response))
	snapshot.Revision = 1
	delete(quotas, keys[0])
	require.Error(t, protovalidate.Validate(response))
}
