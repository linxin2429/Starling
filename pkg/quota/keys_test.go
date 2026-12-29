package quota_test

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
)

func TestKeysAndPlan(t *testing.T) {
	t.Parallel()
	// 独立于 Keys 核对 P4 共享契约 §9.1 的每个拼写和边界，避免漏键、重名。
	plan := map[string]int64{
		"devices_per_tenant":                  1,
		"auto_registered_devices_per_product": 1,
		"sub_devices_per_gateway":             1500,
		"products_per_tenant":                 1,
		"tsl_bytes_per_tenant":                1,
		"rules_per_tenant":                    1,
		"subscriptions_per_tenant":            1,
		"file_storage_bytes_per_tenant":       1_000_000_000_000_000,
		"firmware_storage_bytes_per_tenant":   1,
		"queued_commands_per_tenant":          1,
		"online_connections_per_tenant":       1,
		"uplink_messages_per_day":             1,
		"active_jobs_per_tenant":              1,
		"continuous_jobs_per_tenant":          1,
		"tenant_cas_per_tenant":               1,
		"users_per_tenant":                    1,
		"apps_per_tenant":                     1,
	}
	keys := quota.Keys()
	require.Len(t, keys, len(plan))
	require.NoError(t, quota.ValidatePlan(plan))
	for _, key := range keys {
		require.Contains(t, plan, key)
		deleteTest := maps.Clone(plan)
		delete(deleteTest, key)
		require.Error(t, quota.ValidatePlan(deleteTest), key)
	}
	keys[0] = "unknown"
	require.NoError(t, quota.ValidatePlan(plan))
	for _, tc := range []struct {
		key   string
		value int64
	}{
		{"dashboards_per_tenant", 1},
		{"devices_per_tenant", 0},
		{"users_per_tenant", -1},
		{"sub_devices_per_gateway", 1501},
		{"uplink_messages_per_day", 1_000_000_000_000_001},
	} {
		t.Run(tc.key, func(t *testing.T) {
			bad := maps.Clone(plan)
			bad[tc.key] = tc.value
			require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(quota.Validate(tc.key, tc.value)))
			require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(quota.ValidatePlan(bad)))
		})
	}
}
