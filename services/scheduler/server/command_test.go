package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/conf"
)

// TestCommandsRejectInvalidSettings 确认两个 CLI 入口在连接外部资源前校验各自的配置。
func TestCommandsRejectInvalidSettings(t *testing.T) {
	const file = "../../../configs/scheduler.yaml"
	t.Setenv(conf.EnvPrefix+"QUOTA__PENDING_PER_TENANT", "3000001")
	require.ErrorContains(t, Serve(t.Context(), file), "quota.pending_per_tenant")
	t.Setenv(conf.EnvPrefix+"MIGRATE__APP_ROLE", "bad-role")
	require.ErrorIs(t, Migrate(t.Context(), file, []string{db.MigrateStatus}), db.ErrInvalidIdentifier)
}
