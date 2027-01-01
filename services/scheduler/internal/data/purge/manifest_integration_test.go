//go:build integration

package purge

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/purge/purgetest"
	"github.com/linxin2429/Starling/services/scheduler/internal/data/migrations"
)

func TestPurgeManifest(t *testing.T) {
	m, err := Manifest()
	require.NoError(t, err)
	require.Equal(t, "scheduler", m.Service)
	d := purgetest.New(t)
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}
	extra, err := migrations.GoMigrations(roles)
	require.NoError(t, err)
	d.Migrate(t, migrations.FS, extra, manifest)
	purgetest.AssertManifest(t, d, m)
}
