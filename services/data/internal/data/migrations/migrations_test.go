package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigrations(t *testing.T) {
	t.Parallel()
	for _, r := range []Roles{{App: "app", Platform: "app", Writer: "writer"}, {App: "app", Platform: "platform", Writer: "app"}, {App: "unsafe.name", Platform: "p"}} {
		_, err := GoMigrations(r)
		require.Error(t, err)
	}
	versions, err := GoMigrations(Roles{App: "data_app", Platform: "data_platform", Writer: "data_writer_app"})
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(versions), 3)
	for i := 1; i < len(versions); i++ {
		require.Less(t, versions[i-1].Version, versions[i].Version)
	}
}
