package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrations(t *testing.T) {
	t.Parallel()
	for _, r := range []Roles{{App: "app", Platform: "app"}, {App: "unsafe.name", Platform: "p"}} {
		_, err := GoMigrations(r)
		require.Error(t, err)
	}
	versions, err := GoMigrations(Roles{App: "data_app", Platform: "data_platform"})
	require.NoError(t, err)
	require.Len(t, versions, 2)
	require.Less(t, versions[0].Version, versions[1].Version)
}
