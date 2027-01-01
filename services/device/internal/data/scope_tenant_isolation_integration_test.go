//go:build integration

package data_test

import (
	"testing"

	"github.com/linxin2429/Starling/pkg/clock"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

func TestScopeTenantIsolation(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
		App: d.App, Owner: d.Migrator, Platform: d.Platform, Now: testNow,
		Tables: map[string]pkgtest.TenantRow{
			"device_product_usage":       {},
			"device_registration_window": {"window_start": "date_trunc('hour',$now)"},
			"device_registration_source": {"network": "'2001:db8::/48'"},
			"device_scope_clock":         {"floor_seq": "0"},
			"device_scope_change":        {"ordinal": "0", "kind": "'device.created'"},
			"device_security_source":     {},
			"device_security_window":     {"window_end": "$now + interval '1 minute'"},
			"security_sample": {
				"kind": "'AUTH_FAILURE'", "scope": "'MQTT'", "subject_id": "$tenant",
				"window_start": "$now - interval '1 minute'", "value": "0",
			},
		},
		PlatformColumns: map[string]string{
			"device_scope_change":    "tenant_id,changed_at",
			"device_security_source": "tenant_id,last_end",
			"device_security_window": "tenant_id,window_end",
			"security_sample":        "tenant_id,window_end",
		},
	})
}
