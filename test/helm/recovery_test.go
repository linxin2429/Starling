//go:build helm

package helm_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
	data "github.com/linxin2429/Starling/services/data/conf"
)

// 只有 NATS 服务端需要校验口令。工具箱、迁移、部署门禁和所有常驻单元均不得持有此凭据。
func checkRecoveryIsolation(t *testing.T, cfg composeConfig) {
	t.Helper()
	for name := range cfg.Services {
		svc := cfg.Services[name]
		server := name == "nats" || name == "nats-2" || name == "nats-3"
		found := false
		for _, file := range svc.EnvFiles {
			found = found || strings.HasSuffix(file.Path, "/p3/nats-recovery.env")
		}
		require.Equal(t, server, found, name)
		require.NotContains(t, svc.Environment, "IOT_NATS_INGEST_RECOVERY_PASSWORD", name)
		for _, s := range svc.Secrets {
			require.NotContains(t, s.Source, "ingest_recovery", name)
		}
		for _, m := range svc.Volumes {
			require.NotContains(t, m.Source, "nats_ingest_recovery_password", name)
			require.NotContains(t, m.Source, "nats-recovery.env", name)
		}
	}
}

func TestRecoveryOutsideReleases(t *testing.T) {
	t.Parallel()
	for _, override := range []string{"writerBootstrap=false", "writerBootstrap=true", "migrationAccessFor=app"} {
		all := renderObjects(t, "p1", "--set", override)
		raw, err := yaml.Marshal(all)
		require.NoError(t, err)
		keys := strings.ReplaceAll(strings.ToLower(string(raw)), "_", "-")
		require.NotContains(t, keys, "ingest-recovery", override)
		require.NotContains(t, keys, "recovery--nats", override)
	}
}

func TestRecoveryConfig(t *testing.T) {
	t.Parallel()
	const sample = "../../configs/data-recovery.yaml"
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, b, 0o600))
		return p
	}
	password := rand.Text()
	migrate := "IOT_DATA_MIGRATE__PASSWORD_FILE=" + write("migrate", []byte(rand.Text()))
	nats := "IOT_DATA_RECOVERY__NATS__PASSWORD_FILE=" + write("nats", []byte(password))
	env := []string{migrate, nats}
	opt := conf.WithEnviron(func() []string { return env })
	_, err := data.LoadRecovery(sample, opt)
	require.ErrorContains(t, err, "approvers")
	raw, err := os.ReadFile(sample)
	require.NoError(t, err)
	var cfg object
	require.NoError(t, yaml.Unmarshal(raw, &cfg))
	approvers := field(t, cfg, "recovery.approvers").(object)
	for range 2 {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		approvers[idgen.New().String()] = base64.StdEncoding.EncodeToString(pub)
	}
	raw, err = yaml.Marshal(cfg)
	require.NoError(t, err)
	approved := write("approved.yaml", raw)
	recovery, err := data.LoadRecovery(approved, opt)
	require.NoError(t, err)
	require.NoError(t, recovery.ValidateSource())
	require.Equal(t, []string{"p0", "p1"}, recovery.Recovery.ScriptPools)
	require.Equal(t, 8, recovery.Recovery.NATS.Partitions)
	require.Equal(t, "ingest-recovery", recovery.Recovery.NATS.User)
	require.Equal(t, password, recovery.Recovery.NATS.Password)
	require.Equal(t, "/var/lib/starling/ingest/baseline.json", recovery.Recovery.BaselinePath)
	env = []string{migrate, nats, "IOT_DATA_RECOVERY__NATS__USER=data-writer"}
	wrong, err := data.LoadRecovery(approved, opt)
	require.NoError(t, err)
	require.Error(t, wrong.ValidateSource())
	// 生产使用独立签发的短期身份，不能回退到本地口令。
	jwt := "IOT_DATA_RECOVERY__NATS__CREDS_PATH=" + write("recovery.creds", []byte(rand.Text()))
	env = []string{migrate, jwt, "IOT_DATA_RECOVERY__NATS__USER=", "IOT_DATA_RECOVERY__REPLICAS=3"}
	offline, err := data.LoadRecovery(approved, opt)
	require.NoError(t, err)
	require.NoError(t, offline.ValidateSource())
	require.Empty(t, offline.Recovery.NATS.Password)
	require.Equal(t, 3, offline.Recovery.Replicas)
	env = []string{migrate, nats, jwt}
	mixed, err := data.LoadRecovery(approved, opt)
	require.NoError(t, err)
	require.Error(t, mixed.ValidateSource())
}
