//go:build integration

package healthcheck_test

import (
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/healthcheck"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/health"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
	"github.com/dengxinlin/iot-platform/pkg/testutil/mqtest"
)

// TestRealDependencies 对真实的 PostgreSQL、Valkey、NATS（JetStream）与 TDengine 执行健康检查，
// 并验证口令错误时报告 DOWN。
func TestRealDependencies(t *testing.T) {
	ctx := t.Context()
	pgDSN := mqtest.StartPostgres(t)
	natsURL := mqtest.StartNATS(t)
	vk, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = vk.Terminate() })
	td, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = td.Terminate(ctx) })

	u, err := url.Parse(pgDSN)
	require.NoError(t, err)
	u.User = url.User("iot_test")
	wrongPG := strings.Replace(pgDSN, "iot_test:iot_test@", "iot_test:wrong@", 1)

	cfg := healthcheck.Config{
		Timeout: 30 * time.Second,
		Postgres: []healthcheck.PostgresTarget{
			{Name: "ok", DSN: u.String(), Password: "iot_test"},
			{Name: "wrong-password", DSN: wrongPG},
		},
		Valkey: []healthcheck.ValkeyTarget{
			{Name: "ok", Addrs: []string{vk.Addr}, Password: vk.Password},
			{Name: "wrong-password", Addrs: []string{vk.Addr}, Password: "wrong-password-0"},
		},
		NATS: []healthcheck.NATSTarget{{Name: "ok", Servers: []string{natsURL}}},
		TDengine: []healthcheck.TDengineTarget{
			{Name: "ok", Endpoints: []string{td.Endpoint}, User: testutil.TDengineUser, Password: testutil.TDenginePassword},
		},
	}
	require.NoError(t, cfg.Validate())
	res, err := healthcheck.Run(ctx, healthcheck.Checkers(cfg, nil), cfg.Timeout, 0, time.Second, clock.Real())
	require.NoError(t, err)
	for name, r := range res.Report.Checks {
		want := health.StatusUp
		if strings.HasSuffix(name, "wrong-password") {
			want = health.StatusDown
		}
		assert.Equal(t, want, r.Status, "%s: %s", name, r.Error)
	}
	assert.Len(t, res.Report.Checks, 6)
}
