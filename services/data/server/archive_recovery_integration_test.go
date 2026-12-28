//go:build integration

package server

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/clock"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func TestArchiveRecoveryCommand(t *testing.T) {
	pg, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := testutil.NewDB(t, pg, clock.Real())
	t.Setenv(conf.EnvPrefix+"APP__ENV", "test")
	t.Setenv(conf.EnvPrefix+"MIGRATE__DSN", d.Database.MigratorDSN)
	t.Setenv(conf.EnvPrefix+"MIGRATE__PASSWORD", d.Database.Password)
	path := filepath.Join(t.TempDir(), "missing.yaml")
	run := func(args ...string) string {
		t.Helper()
		var out bytes.Buffer
		cmd := cli.NewRootCommand(cli.Spec{Name: "data", Commands: []*cobra.Command{ArchiveRecoveryCommand()}, Out: &out})
		cmd.SetArgs(append([]string{"--config", path, "archive-recovery"}, args...))
		require.NoError(t, cmd.ExecuteContext(t.Context()))
		return out.String()
	}
	require.Contains(t, run("status"), "revision=1 recovering=false timeline_ok=true")
	request := uuid.NewString()
	for range 2 {
		require.Contains(t, run("begin", "--expected-revision", "1", "--request-id", request), "revision=2 recovering=true")
	}
	from := clock.Real().Now().UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano)
	require.Contains(t, run("finish", "--expected-revision", "2", "--request-id", uuid.NewString(),
		"--verified", "--trusted-from", from), "revision=3 recovering=false timeline_ok=true")
	require.Contains(t, run("status"), "trusted_from="+from)
}
