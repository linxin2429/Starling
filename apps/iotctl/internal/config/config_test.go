package config_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/config"
	"github.com/linxin2429/Starling/pkg/crypto"
)

func TestStrictSecrets(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	token := crypto.RandomToken(32)
	sum := sha256.Sum256([]byte(token))
	path := filepath.Join(dir, "dev-secret.sha256")
	require.NoError(t, os.WriteFile(path, []byte(hex.EncodeToString(sum[:])+"\n"), 0o600))
	for _, env := range []string{config.EnvDev, config.EnvTest, config.EnvStaging, config.EnvProd} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			_, err := config.Load("", false, func() []string {
				return []string{
					"IOT_IOTCTL_ENV=" + env,
					"IOT_IOTCTL_DEV_SECRET_SHA256_FILE=" + path,
					"IOT_IOTCTL_PG__IMPORTER_PASSWORD=dev-importer",
					"IOT_IOTCTL_NATS__PASSWORD=" + token,
					"IOT_IOTCTL_HEALTH__NATS__SERVERS=nats://one:4222,nats://u:dev-pass@two:4222",
					"IOT_IOTCTL_TDENGINE__PASSWORD=taosdata",
				}
			})
			if env == config.EnvDev || env == config.EnvTest {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "nats.password: 命中禁止使用的密钥指纹")
			assert.Contains(t, err.Error(), "tdengine.password")
			assert.Contains(t, err.Error(), "pg.importer_password")
			assert.Contains(t, err.Error(), "health.nats.0.servers.1")
			assert.NotContains(t, err.Error(), token)
			assert.NotContains(t, err.Error(), "taosdata")
		})
	}
}

func TestLoad(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "iotctl.yaml")
	yaml := "env: staging\ntdengine:\n  endpoints: [td:6041]\n  user: root\n" +
		"health:\n  timeout: 3s\n  services:\n    - name: device\n      url: http://device:9090/readyz\n" +
		"migrate:\n  bin_dir: /usr/local/bin\n  services: [iam, device]\n" +
		"nats:\n  servers: [\"nats://nats:4222\"]\n  user: iotctl\n"
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
	secret := filepath.Join(dir, "td-password")
	require.NoError(t, os.WriteFile(secret, []byte("s3cret-Value-2026\n"), 0o600))

	environ := func() []string {
		return []string{
			"IOT_IOTCTL_TDENGINE__PASSWORD_FILE=" + secret, "IOT_IOTCTL_KMS__PROVIDER=transit",
			"IOT_IOTCTL_NATS__PASSWORD=nats-Secret-2026",
		}
	}
	cfg, err := config.Load(path, true, environ)
	require.NoError(t, err)
	assert.Equal(t, config.EnvStaging, cfg.Env)
	assert.False(t, cfg.IsProd())
	assert.Equal(t, []string{"td:6041"}, cfg.TDengine.Endpoints)
	assert.Equal(t, "s3cret-Value-2026", cfg.TDengine.Password)
	assert.Equal(t, "transit", cfg.KMS.Provider)
	assert.Equal(t, 3*time.Second, cfg.Health.Timeout)
	assert.Equal(t, "device", cfg.Health.Services[0].Name)
	assert.Equal(t, []string{"iam", "device"}, cfg.Migrate.Services)
	assert.Equal(t, []string{"nats://nats:4222"}, cfg.NATS.Servers)
	assert.Equal(t, "iotctl", cfg.NATS.User)
	assert.Equal(t, "nats-Secret-2026", cfg.NATS.Password)
	assert.Equal(t, "iotctl", cfg.NATS.Name, "连接名默认为 iotctl")
	require.NoError(t, cfg.NATS.Validate())

	cfg, err = config.Load(filepath.Join(dir, "missing.yaml"), false, func() []string { return nil })
	require.NoError(t, err, "默认文件可以不存在")
	assert.Equal(t, config.EnvDev, cfg.Env)
	assert.Equal(t, "local", cfg.KMS.Provider)

	_, err = config.Load(filepath.Join(dir, "missing.yaml"), true, nil)
	require.Error(t, err, "显式指定的文件必须存在")

	_, err = config.Load(path, true, func() []string { return []string{"IOT_IOTCTL_ENV=qa"} })
	require.Error(t, err, "env 非法")

	cfg, err = config.Load(path, true, func() []string { return []string{"IOT_IOTCTL_ENV=prod"} })
	require.NoError(t, err)
	assert.True(t, cfg.IsProd())
}

func TestValidate(t *testing.T) {
	t.Parallel()
	for _, env := range []string{config.EnvDev, config.EnvTest, config.EnvStaging, config.EnvProd} {
		c := config.Default()
		c.Env = env
		require.NoError(t, c.Validate())
	}
	c := config.Default()
	c.Env = "x"
	require.Error(t, c.Validate())
}
