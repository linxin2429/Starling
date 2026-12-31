package catalog

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/quota"
)

func TestPlanQuotas(t *testing.T) {
	t.Parallel()
	c := load(t)
	const gib = 1 << 30
	// 配额设计 §5.4，按 basic、standard、enterprise 排列，platform 与 standard 同值。
	expected := map[string][3]int64{
		quota.DevicesPerTenant:                {10000, 100000, 1000000},
		quota.AutoRegisteredDevicesPerProduct: {5000, 50000, 500000},
		quota.SubDevicesPerGateway:            {200, 1500, 1500},
		quota.ProductsPerTenant:               {100, 1000, 5000},
		quota.TSLBytesPerTenant:               {256 << 20, gib, 8 * gib},
		quota.RulesPerTenant:                  {100, 1000, 5000},
		quota.SubscriptionsPerTenant:          {5, 20, 100},
		quota.FileStorageBytesPerTenant:       {10 * gib, 100 * gib, 1024 * gib},
		quota.FirmwareStorageBytesPerTenant:   {5 * gib, 50 * gib, 500 * gib},
		quota.QueuedCommandsPerTenant:         {10000, 200000, 2000000},
		quota.OnlineConnectionsPerTenant:      {10000, 100000, 1000000},
		quota.UplinkMessagesPerDay:            {10000000, 1000000000, 10000000000},
		quota.ActiveJobsPerTenant:             {10, 50, 200},
		quota.ContinuousJobsPerTenant:         {2, 10, 50},
		quota.TenantCAsPerTenant:              {2, 10, 20},
		quota.UsersPerTenant:                  {100, 1000, 10000},
		quota.AppsPerTenant:                   {5, 50, 1000},
	}
	for code, column := range map[string]int{"basic": 0, "standard": 1, "enterprise": 2, "platform": 1} {
		p, ok := c.Plan(code)
		require.True(t, ok)
		require.Len(t, p.Quotas, len(expected))
		for k, values := range expected {
			assert.Equal(t, values[column], p.Quotas[k], "%s/%s", code, k)
		}
		clear(p.Quotas)
	}
	for _, p := range c.Plans(true) {
		require.Len(t, p.Quotas, len(expected))
		clear(p.Quotas)
		fresh, ok := c.Plan(p.Code)
		require.True(t, ok)
		require.Len(t, fresh.Quotas, len(expected))
	}
}

func TestPlanQuotasStrictInput(t *testing.T) {
	t.Parallel()
	const entry = "sub_devices_per_gateway: 200"
	for _, replacement := range []string{
		"", "new_key: 1", "new_key: 1\n      " + entry, entry + "\n      " + entry,
		"sub_devices_per_gateway: 1501", "sub_devices_per_gateway: 0", "sub_devices_per_gateway: -1",
		"sub_devices_per_gateway: 2.3", "sub_devices_per_gateway: \"100\"", "sub_devices_per_gateway: null",
	} {
		var f plansFile
		bad := strings.Replace(string(plansYAML), entry, replacement, 1)
		err := decode([]byte(bad), &f)
		if err == nil {
			_, err = convertPlans(f.Plans)
		}
		require.Error(t, err, replacement)
	}
}
