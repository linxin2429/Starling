package db_test

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/db"
)

// strongSecret 根据种子生成测试用的强口令，避免在仓库中出现口令字面量。
func strongSecret(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

// TestConfigSecrets 校验 db.Config 的密钥标签：生产环境拒绝 deploy/compose 的开发口令，
// 不论口令放在 password 字段还是内嵌在连接串中（CFG-50、CFG-53）。
func TestConfigSecrets(t *testing.T) {
	t.Parallel()
	pwd := strongSecret("db")
	tests := []struct {
		name     string
		dsn      string
		password string
		wantErr  string
	}{
		{name: "连接串不含口令且未配置口令（证书认证）", dsn: "postgres://device_app@pgbouncer:6432/iot_device?sslmode=verify-full"},
		{name: "口令字段为强口令", dsn: "postgres://device_app@pgbouncer:6432/iot_device", password: pwd},
		{name: "连接串内嵌强口令", dsn: "postgres://device_app:" + pwd + "@pgbouncer:6432/iot_device"},
		{
			name: "口令字段为 compose 开发口令", dsn: "postgres://iot_app@postgres:5432/iot_device", password: "dev-pg-app",
			wantErr: "password: 疑似开发或测试环境的口令",
		},
		{
			name: "URL 连接串内嵌 compose 开发口令", dsn: "postgres://iot_app:dev-pg-app@postgres:5432/iot_device",
			wantErr: "dsn: 内嵌口令疑似开发或测试环境的口令",
		},
		{
			name: "键值对连接串内嵌默认口令", dsn: "host=postgres user=postgres password=postgres dbname=iot_device",
			wantErr: "dsn: 内嵌口令使用了已知的默认值或弱口令",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := db.DefaultConfig("device")
			cfg.DSN, cfg.Password = tt.dsn, tt.password
			err := conf.CheckSecrets(cfg, conf.SecretPolicy{})
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "dev-pg-app", "错误信息不得包含口令（CFG-51）")
		})
	}
}

// TestLoadRejectsDevPasswordInProd 模拟服务配置加载：app.env=prod 时连接串内嵌开发口令即拒绝启动。
func TestLoadRejectsDevPasswordInProd(t *testing.T) {
	t.Parallel()
	type serviceConfig struct {
		App app.Config `koanf:"app"`
		DB  db.Config  `koanf:"db"`
	}
	for _, env := range []string{app.EnvProd, app.EnvDev} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			cfg := serviceConfig{App: app.DefaultConfig("device"), DB: db.DefaultConfig("device")}
			err := conf.Load(&cfg, conf.WithEnvPrefix("IOT_DEVICE_"), conf.WithEnviron(func() []string {
				return []string{
					"IOT_DEVICE_APP__ENV=" + env,
					"IOT_DEVICE_DB__DSN=postgres://iot_app:dev-pg-app@postgres:5432/iot_device",
				}
			}))
			if env == app.EnvProd {
				require.ErrorContains(t, err, "db.dsn: 内嵌口令疑似开发或测试环境的口令")
				return
			}
			require.NoError(t, err)
		})
	}
}
