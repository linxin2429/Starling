//go:build integration

package server

import (
	"testing"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/pki/conf"
)

func TestSecurityTenantIsolation(t *testing.T) {
	cfg := conf.DefaultConfig()
	e := &testEnv{cfg: &cfg, tenant: idgen.NewString(), config: "../../../configs/pki.yaml"}
	prepareDB(t, e)
	testutil.CheckTenantIsolation(t, testutil.TenantIsolation{
		App: e.app, Platform: e.platform, TenantID: e.tenant,
		Tables: map[string]testutil.TenantRow{
			"security_sample": {
				"kind": "'CERT_EXPIRING'", "scope": "'LEAF'", "complete": "true",
				"window_start": "$now - interval '1 day'", "value": "1",
			},
		},
		PlatformColumns: map[string]string{"security_sample": "tenant_id,resolved"},
	})
}
