package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGoMigrations(t *testing.T) {
	t.Parallel()
	for _, bad := range []Roles{
		{App: "ota_app", Platform: "ota_app"},
		{App: "ota_app"},
		{Platform: "ota_platform"},
		{App: "ota_app;", Platform: "ota_platform"},
		{App: "ota_app", Platform: "ota-platform"},
	} {
		_, err := GoMigrations(bad)
		require.Error(t, err, "%+v", bad)
	}
	m, err := GoMigrations(Roles{App: "ota_app", Platform: "ota_platform"})
	require.NoError(t, err)
	require.Len(t, m, 3)
}
