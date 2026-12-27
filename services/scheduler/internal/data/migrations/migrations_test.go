package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRoles(t *testing.T) {
	for _, r := range []Roles{{"a", "a"}, {"", "p"}, {"a", ""}, {"a", "p;alter"}, {"bad.sql", "platform"}} {
		_, err := GoMigrations(r)
		require.Error(t, err)
	}
	gm, err := GoMigrations(Roles{"scheduler_app", "scheduler_platform"})
	require.NoError(t, err)
	require.Len(t, gm, 2)
}
