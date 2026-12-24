//go:build integration && chaos

package server

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// TestStatusDatabaseOutage 验证真实的五分钟故障窗口和重投退避。关闭此测试库的新连接，
// 终止该库的全部已有连接，避免停止整个共享实例影响其他测试。
func TestStatusDatabaseOutage(t *testing.T) {
	e := newConsumerEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	dev := e.create(t, ctx, product, "dev-outage").GetDevice()
	admin, err := pgx.Connect(t.Context(), pg.AdminDSN())
	require.NoError(t, err)
	defer admin.Close(t.Context())
	dbName := e.db.Database.Name
	alter := "ALTER DATABASE " + pgx.Identifier{dbName}.Sanitize() + " WITH ALLOW_CONNECTIONS "
	_, err = admin.Exec(t.Context(), alter+"false")
	require.NoError(t, err)
	_, err = admin.Exec(t.Context(), `SELECT pg_terminate_backend(pid)
FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`, dbName)
	require.NoError(t, err)

	start := time.Now()
	id := e.publish(t, e.status(tenant, product, dev, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, 8, start))
	const nak = `iot_mq_messages_handled_total{consumer="device-status",result="nak"}`
	e.waitMetric(t, nak, 2)
	require.Eventually(t, func() bool { return time.Since(start) >= 5*time.Minute },
		5*time.Minute+5*time.Second, time.Second)
	require.False(t, e.inDLQ(t, statusDurable, id))
	t.Logf("故障持续 %s，期间重投次数 %.0f", time.Since(start), e.metric(t, nak))

	_, err = admin.Exec(t.Context(), alter+"true")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return e.metric(t, `iot_device_status_events_total{result="applied",state="online"}`) == 1
	}, 6*time.Minute, time.Second, "数据库恢复后状态应最终生效")
	// 跨过了内部令牌的 60 秒有效期，恢复后重新签发。
	got := e.getDevice(t, e.user(t, tenant, "", principal.ScopeAll), dev.GetName())
	require.Equal(t, int64(8), got.GetConnectivity().GetEpoch())
	require.False(t, e.inDLQ(t, statusDurable, id))
	require.Zero(t, e.metric(t, `iot_mq_dlq_messages_total{consumer="device-status",reason="max_deliver",svc="device"}`))
}
