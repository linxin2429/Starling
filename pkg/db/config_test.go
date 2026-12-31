package db

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDSN = "postgres://device_app@127.0.0.1:5432/iot_device?sslmode=disable"

func validConfig() Config {
	c := DefaultConfig("device")
	c.DSN = testDSN
	return c
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(c *Config)
		wantErr string
	}{
		{name: "default ok", mutate: func(*Config) {}},
		{name: "empty dsn", mutate: func(c *Config) { c.DSN = "" }, wantErr: "db.dsn 不能为空"},
		{name: "bad dsn", mutate: func(c *Config) { c.DSN = "postgres://u:p@[::1" }, wantErr: "db.dsn 格式非法"},
		{name: "max conns zero", mutate: func(c *Config) { c.MaxConns = 0 }, wantErr: "db.max_conns"},
		{name: "max conns too big", mutate: func(c *Config) { c.MaxConns = 1001 }, wantErr: "db.max_conns"},
		{name: "min conns above max", mutate: func(c *Config) { c.MinConns = 21 }, wantErr: "db.min_conns"},
		{name: "negative timeout", mutate: func(c *Config) { c.LockTimeout = -time.Second }, wantErr: "db.lock_timeout 不能为负"},
		{name: "bad exec mode", mutate: func(c *Config) { c.QueryExecMode = "fast" }, wantErr: "db.query_exec_mode"},
		{name: "retries too many", mutate: func(c *Config) { c.TxMaxRetries = 11 }, wantErr: "db.tx_max_retries"},
		{name: "retry delay invalid", mutate: func(c *Config) { c.TxRetryMaxDelay = time.Millisecond }, wantErr: "tx_retry_base_delay"},
		{name: "no retry ignores delays", mutate: func(c *Config) { c.TxMaxRetries, c.TxRetryBaseDelay = 0, 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig()
			tt.mutate(&c)
			err := c.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestConfigValidateDoesNotLeakPassword(t *testing.T) {
	t.Parallel()
	c := validConfig()
	c.DSN = "postgres://u:supersecret@[::1"
	err := c.Validate()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "supersecret")
}

func TestParseQueryExecMode(t *testing.T) {
	tests := []struct {
		in   string
		want pgx.QueryExecMode
	}{
		{"", pgx.QueryExecModeCacheStatement},
		{QueryExecModeCacheStatement, pgx.QueryExecModeCacheStatement},
		{QueryExecModeCacheDescribe, pgx.QueryExecModeCacheDescribe},
		{QueryExecModeDescribeExec, pgx.QueryExecModeDescribeExec},
		{QueryExecModeExec, pgx.QueryExecModeExec},
		{QueryExecModeSimpleProtocol, pgx.QueryExecModeSimpleProtocol},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			t.Parallel()
			got, err := parseQueryExecMode(tt.in)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestPoolConfig(t *testing.T) {
	t.Parallel()
	// 默认配置不下发三类超时启动参数，兼容 PgBouncer 事务池（PG-05、PG-42）。
	def := validConfig()
	defPool, err := def.poolConfig()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"application_name": "device"}, defPool.ConnConfig.RuntimeParams)
	assert.Zero(t, def.StatementTimeout)
	assert.Zero(t, def.LockTimeout)
	assert.Zero(t, def.IdleInTxTimeout)

	// 直连主库显式设置超时时，只下发非零项。
	c := validConfig()
	c.Password = "s3cret"
	c.MinConns = 2
	c.QueryExecMode = QueryExecModeSimpleProtocol
	c.StatementTimeout = 5 * time.Second
	c.LockTimeout = 2 * time.Second
	c.IdleInTxTimeout = 0
	pc, err := c.poolConfig()
	require.NoError(t, err)
	assert.Equal(t, int32(20), pc.MaxConns)
	assert.Equal(t, int32(2), pc.MinConns)
	assert.Equal(t, time.Hour, pc.MaxConnLifetime)
	assert.Equal(t, 5*time.Minute, pc.MaxConnLifetimeJitter)
	assert.Equal(t, 30*time.Minute, pc.MaxConnIdleTime)
	assert.Equal(t, time.Minute, pc.HealthCheckPeriod)
	assert.Equal(t, 5*time.Second, pc.ConnConfig.ConnectTimeout)
	assert.Equal(t, "s3cret", pc.ConnConfig.Password)
	assert.Equal(t, pgx.QueryExecModeSimpleProtocol, pc.ConnConfig.DefaultQueryExecMode)
	assert.Equal(t, "5000", pc.ConnConfig.RuntimeParams["statement_timeout"])
	assert.Equal(t, "2000", pc.ConnConfig.RuntimeParams["lock_timeout"])
	assert.Equal(t, "device", pc.ConnConfig.RuntimeParams["application_name"])
	assert.NotContains(t, pc.ConnConfig.RuntimeParams, "idle_in_transaction_session_timeout")
}

func TestPoolConfigInvalid(t *testing.T) {
	t.Parallel()
	_, err := Config{}.poolConfig()
	require.ErrorContains(t, err, "db: 配置非法")
}

func TestDefaultMigrateConfig(t *testing.T) {
	t.Parallel()
	c := DefaultMigrateConfig("device")
	c.DSN = testDSN
	assert.Equal(t, "device-migrate", c.ApplicationName)
	assert.Equal(t, 15*time.Minute, c.StatementTimeout)
	assert.Equal(t, 5*time.Second, c.LockTimeout)
	assert.Equal(t, time.Minute, c.IdleInTxTimeout)
	assert.Equal(t, 0, c.TxMaxRetries)
	pc, err := c.poolConfig()
	require.NoError(t, err)
	assert.Equal(t, "900000", pc.ConnConfig.RuntimeParams["statement_timeout"])
	assert.Equal(t, "5000", pc.ConnConfig.RuntimeParams["lock_timeout"])
	assert.Equal(t, "60000", pc.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"])
}
