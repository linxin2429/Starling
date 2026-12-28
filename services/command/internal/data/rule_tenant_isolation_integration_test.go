//go:build integration

package data

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/command/internal/testutil"
)

func TestRuleTenantIsolation(t *testing.T) {
	pg, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := testutil.NewDB(t, pg, clock.Real())
	pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
		App: d.App, Owner: d.Migrator, Platform: d.Platform,
		Tables: map[string]pkgtest.TenantRow{
			"command_rule_action": {
				"expire_at": "$now + interval '1 hour'", "write_state": "'READY'", "write_generation": "0",
				"review_trigger": "''", "created_by": "'system:rule'",
			},
			"command_resend_cursor": {},
		},
		PlatformColumns: map[string]string{
			"command_rule_action":   "tenant_id,command_id,created_at,review_at,finished_at,write_state",
			"command_resend_cursor": "tenant_id,id,next_at",
		},
	})
}
