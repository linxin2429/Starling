//go:build integration

package data_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestGatewayIndexExplain 使用应用账号在 RLS 下验证最后一个挂载名额的计数和分页代价。
func TestGatewayIndexExplain(t *testing.T) {
	if os.Getenv("IOT_DEVICE_EXPLAIN") != "1" {
		t.Skip("IOT_DEVICE_EXPLAIN=1 执行百万行设备的计划检查")
	}
	e := newDeviceEnv(t)
	explainSeed(t, e.admin)
	gateway := uuid.MustParse("30000000-0000-7000-8000-000000000001")
	e.exec(t, `UPDATE device SET gateway_id=$1,gateway_changed_at=now()
WHERE id IN (SELECT id FROM device WHERE tenant_id=$2 AND id>$1 ORDER BY id LIMIT 1499)`, gateway, explainTenant)
	e.exec(t, "ANALYZE device")
	require.NoError(t, e.tx.InTx(t.Context(), explainTenant, func(ctx context.Context) error {
		tx, ok := e.db.App.Tx(ctx)
		require.True(t, ok)
		var id string
		require.NoError(t, tx.Raw("SELECT id FROM device WHERE tenant_id=? AND id=? FOR NO KEY UPDATE", explainTenant, gateway).Row().Scan(&id))
		require.Equal(t, gateway.String(), id)
		for _, sql := range []string{
			"SELECT count(*) FROM device WHERE tenant_id=? AND gateway_id=? AND deleted_at IS NULL",
			"SELECT id FROM device WHERE tenant_id=? AND gateway_id=? AND deleted_at IS NULL ORDER BY id LIMIT 51",
			"SELECT id FROM device WHERE tenant_id=? AND gateway_id=? AND deleted_at IS NULL ORDER BY id FOR NO KEY UPDATE",
		} {
			var lines []string
			require.NoError(t, tx.Raw("EXPLAIN (ANALYZE,BUFFERS) "+sql, explainTenant, gateway).Scan(&lines).Error)
			plan := strings.Join(lines, "\n")
			t.Logf("%s\n%s", sql, plan)
			require.Contains(t, plan, "idx_device_tenant_id_gateway_id")
		}
		return nil
	}))
}
