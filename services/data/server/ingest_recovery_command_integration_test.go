//go:build integration

package server

import (
	"bytes"
	"encoding/base64"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// 命令从环境变量读取连接参数，t.Setenv 不能用于并行用例，因此与 TestIngestRecovery 分开。
func TestIngestRecoveryCommand(t *testing.T) {
	cluster, err := pkgtest.StartDurablePostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Terminate()) })
	i := recoveryInspector(t, clock.Real().Now().Add(-time.Hour))
	newRecoveryRig(t, testutil.NewDB(t, cluster, clock.Real()), i).command(t)
}

func (r *recoveryRig) command(t *testing.T) {
	r.round(t)
	dir := t.TempDir()
	file := func(name string, raw []byte) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, raw, 0o600))
		return p
	}
	t.Setenv(conf.EnvPrefix+"APP__ENV", "test")
	t.Setenv(conf.EnvPrefix+"MIGRATE__DSN", r.d.Database.MigratorDSN)
	t.Setenv(conf.EnvPrefix+"MIGRATE__PASSWORD", r.d.Database.Password)
	t.Setenv(conf.EnvPrefix+"RECOVERY__NATS__PASSWORD_FILE", file("readonly", []byte(idgen.New().String())))
	i := r.job.Inspector
	b, err := json.Marshal(i.Baseline)
	require.NoError(t, err)
	base := file("baseline.json", b)
	cfg := `recovery:
  baseline_path: "` + base + `"
  script_pools: [fast]
  replicas: 1
  nats:
    servers: ["` + i.Conn.NATS().ConnectedUrl() + `"]
    partitions: 1
    user: ingest-recovery
  approvers:
`
	for id, key := range r.job.Keys {
		cfg += "    " + id.String() + ": " + base64.StdEncoding.EncodeToString(key) + "\n"
	}
	path := file("data.yaml", []byte(cfg))
	run := func(args ...string) ([]byte, error) {
		var out bytes.Buffer
		cmd := cli.NewRootCommand(cli.Spec{Name: "data", Commands: []*cobra.Command{IngestRecoveryCommand()}, Out: &out})
		cmd.SetArgs(append([]string{"--config", path, "ingest-recovery"}, args...))
		err := cmd.ExecuteContext(t.Context())
		return out.Bytes(), err
	}
	raw, err := run("inspect", "--action", "timeline", "--epoch", r.j.Epoch.String())
	require.NoError(t, err)
	var q coverage.RecoveryRequest
	require.NoError(t, json.Unmarshal(raw, &q))
	require.Equal(t, coverage.Timeline, q.Action)
	raw, err = run("inspect", "--action", "seal", "--epoch", r.j.Epoch.String())
	require.NoError(t, err)
	manifest := file("approval.json", raw)
	approvals := file("signatures.json", r.approve(t, raw))
	_, err = run("apply", "--action", "activate", "--manifest", manifest, "--approvals", approvals)
	require.Error(t, err)
	for range 2 {
		_, err = run("apply", "--manifest", manifest, "--approvals", approvals)
		require.NoError(t, err)
	}
	require.Error(t, r.j.Activate(t.Context(), i.Baseline, i.Pools))
}
