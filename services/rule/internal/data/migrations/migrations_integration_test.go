//go:build integration

package migrations_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestRoleIsolation(t *testing.T) {
	pools := testkit.Open(t)
	ctx := t.Context()
	var count int
	require.NoError(t, pools.Migrate.Conn(ctx).Raw(`SELECT COUNT(*) FROM pg_catalog.pg_class
 WHERE relname LIKE 'rule_%' AND relkind IN ('r','p') AND NOT (relrowsecurity AND relforcerowsecurity)`).Scan(&count).Error)
	require.Zero(t, count)
	require.NoError(t, pools.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var ids []string
		return pools.Platform.Conn(ctx).Raw("SELECT tenant_id FROM rule_catalog").Scan(&ids).Error
	}))
	probePlatform := func(sql string) error {
		return pools.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			return pools.Platform.Conn(ctx).Exec(sql).Error
		})
	}
	require.NoError(t, probePlatform("SELECT tenant_id,id,state,end_time,progress_time FROM rule_task LIMIT 1"))
	for _, query := range []string{
		"SELECT generation FROM rule_catalog",
		"SELECT params FROM rule_task",
		"SELECT checkpoint FROM rule_task",
		"SELECT result FROM rule_task",
		"SELECT wrapped FROM tenant_data_key",
		"SELECT tenant_id FROM tenant_data_key",
		"SELECT tenant_id FROM rule_action", "SELECT tenant_id FROM rule_device_gap",
	} {
		err := probePlatform(query)
		require.ErrorContains(t, err, "42501", query)
	}
	require.Error(t, pools.App.InTx(db.WithTenant(ctx, idgen.NewString()), func(ctx context.Context) error {
		return pools.App.Conn(ctx).Exec("TRUNCATE TABLE rule_definition").Error
	}))
}
