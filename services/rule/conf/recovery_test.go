package conf

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/conf"
)

// 恢复命令与执行单元共用一份环境变量，只读取两处连接，其余凭据缺失或无效都不影响它。
func TestLoadRecovery(t *testing.T) {
	env := []string{
		EnvPrefix + "APP__ENV=test", EnvPrefix + "DB__DSN=postgres://rule_app@localhost/iot_rule",
		EnvPrefix + "NATS__SERVERS=nats://localhost:4222", EnvPrefix + "KMS__LOCAL__KEYS_FILE=/absent",
		EnvPrefix + "DB_PLATFORM__PASSWORD_FILE=/absent",
	}
	load := func(extra ...string) (Recovery, error) {
		return LoadRecovery("", conf.WithEnviron(func() []string { return append(env[:len(env):len(env)], extra...) }))
	}
	c, err := load()
	require.NoError(t, err)
	require.Equal(t, "rule-eval", c.NATS.User)
	_, err = load(EnvPrefix + "DB__ALLOW_PLATFORM=true")
	require.ErrorContains(t, err, "平台账号")
	_, err = load(EnvPrefix + "NATS__SERVERS=")
	require.Error(t, err)
}
