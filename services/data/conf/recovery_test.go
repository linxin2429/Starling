package conf

import (
	"crypto/ed25519"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestRecoveryConfig(t *testing.T) {
	dir := t.TempDir()
	public := func() string {
		key, _, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		return base64.StdEncoding.EncodeToString(key)
	}
	id1, id2 := idgen.New().String(), idgen.New().String()
	cfg := filepath.Join(dir, "recovery.yaml")
	source := `recovery:
  baseline_path: "baseline.json"
  script_pools: [fast]
  replicas: 1
  nats:
    servers: ["nats://127.0.0.1:4222"]
    partitions: 1
    user: ingest-recovery
  approvers:
    "` + id1 + `": "` + public() + `"
    "` + id2 + `": "` + public() + `"
`
	require.NoError(t, os.WriteFile(cfg, []byte(source), 0o600))
	t.Setenv(EnvPrefix+"APP__ENV", "test")
	t.Setenv(EnvPrefix+"MIGRATE__DSN", "postgres://localhost/iot_data")
	password := filepath.Join(dir, "secret")
	require.NoError(t, os.WriteFile(password, []byte(idgen.New().String()), 0o600))
	t.Setenv(EnvPrefix+"RECOVERY__NATS__PASSWORD_FILE", password)
	c, err := LoadRecovery(cfg)
	require.NoError(t, err)
	require.NoError(t, c.ValidateSource())
	c.Recovery.NATS.User = "data-writer"
	require.Error(t, c.ValidateSource())
	c.Recovery.NATS.User = ""
	c.Recovery.NATS.CredsPath = "readonly.creds"
	require.Error(t, c.ValidateSource())
	c.Recovery.NATS.Password = ""
	require.NoError(t, c.ValidateSource())
	c.Recovery.NATS.Token = idgen.New().String()
	require.Error(t, c.ValidateSource())
	c.Recovery.Approvers[id1] = c.Recovery.Approvers[id2]
	require.Error(t, c.Validate())
	delete(c.Recovery.Approvers, id1)
	require.Error(t, c.Validate())
}
