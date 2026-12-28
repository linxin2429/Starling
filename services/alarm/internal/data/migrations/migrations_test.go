package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRoleAndMigrationOrder(t *testing.T) {
	for _, r := range []Roles{
		{App: "alarm_app", Platform: "alarm_app"},
		{App: "alarm_app", Platform: ""},
		{App: "alarm-app", Platform: "alarm_platform"},
	} {
		_, err := GoMigrations(r)
		require.Error(t, err)
	}
	migrations, err := GoMigrations(Roles{App: "alarm_app", Platform: "alarm_platform"})
	require.NoError(t, err)
	require.NotEmpty(t, migrations)
	var previous int64
	for _, m := range migrations {
		require.Greater(t, m.Version, previous)
		require.NotNil(t, m.UpFnContext)
		require.NotNil(t, m.DownFnContext)
		previous = m.Version
	}
	// 所有共享表迁移完成后才能放行依赖最终权限的运行时。
	require.Equal(t, schemaVersion, previous)
	require.Greater(t, schemaVersion, int64(20261227131700))
}
