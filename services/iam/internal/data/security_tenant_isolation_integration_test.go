//go:build integration

package data_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

func TestSecurityTenantIsolation(t *testing.T) {
	_, err := migrations.GoMigrations(migrations.Roles{App: "iam_app", Platform: "iam_app"})
	require.Error(t, err)
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	tenant := idgen.NewString()
	pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
		TenantID: tenant, App: d.App, Owner: d.Migrator, Platform: d.Platform, Now: testNow,
		Tables: map[string]pkgtest.TenantRow{
			"security_sample": {
				"kind": "'auth_failure'", "scope": "'iam'", "subject_id": "$tenant", "value": "0",
				"window_start": "date_trunc('minute',$now)", "window_end": "date_trunc('minute',$now) + interval '1 minute'",
			},
		},
	})
	ctx := db.WithTenant(t.Context(), tenant)
	// 过期清理需要行锁权限。列授权和限制策略共同保证样本及其时间戳不能修改。
	for _, q := range []string{
		"SELECT limit_value FROM security_sample",
		"UPDATE security_sample SET value=9",
		"UPDATE security_sample SET updated_at=now()",
	} {
		err := d.App.InTx(ctx, func(ctx context.Context) error { return d.App.Conn(ctx).Exec(q).Error })
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), q)
	}
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		var id string
		const q = "SELECT id FROM security_sample WHERE tenant_id=? FOR UPDATE SKIP LOCKED"
		return d.App.Conn(ctx).Raw(q, tenant).Row().Scan(&id)
	}))
}
