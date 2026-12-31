package db

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// 查询执行模式（对应 pgx.QueryExecMode）。经 PgBouncer 事务池且未开启 max_prepared_statements 时
// 必须使用 QueryExecModeSimpleProtocol（PG-67）。
const (
	QueryExecModeCacheStatement = "cache_statement"
	QueryExecModeCacheDescribe  = "cache_describe"
	QueryExecModeDescribeExec   = "describe_exec"
	QueryExecModeExec           = "exec"
	QueryExecModeSimpleProtocol = "simple_protocol"
)

// 配置取值上限。
const (
	maxPoolConns  = 1000
	maxTxRetries  = 10
	minRetryDelay = time.Millisecond
)

// Config 是 PostgreSQL 连接池配置，通常内嵌在服务配置的 db 键下。
type Config struct {
	// DSN 为不含口令的连接串，例如 postgres://device_app@pgbouncer:6432/iot_device?sslmode=require。
	// 生产环境下若连接串内嵌口令，同样执行密钥检查（CFG-53）。
	DSN string `koanf:"dsn" secret:"dsn"`
	// Password 为口令，通过 IOT_<SVC>_DB__PASSWORD_FILE 注入；为空时使用 DSN 或 PGPASSWORD 中的口令
	// （证书认证等无口令场景），非空时生产环境执行密钥检查。
	Password string `koanf:"password" secret:"optional"`
	// ApplicationName 为 application_name，便于在 pg_stat_activity 中定位来源，默认取服务名。
	ApplicationName string `koanf:"application_name"`
	// MaxConns 为连接池上限，取值 1～1000，默认 20。
	MaxConns int32 `koanf:"max_conns"`
	// MinConns 为连接池保持的最少连接数，默认 0（按需建立）。
	MinConns int32 `koanf:"min_conns"`
	// MaxConnLifetime 为单个连接的最长存活时间，默认 1h。
	MaxConnLifetime time.Duration `koanf:"max_conn_lifetime"`
	// MaxConnLifetimeJitter 为最长存活时间的随机抖动，避免连接同时重建，默认 5m。
	MaxConnLifetimeJitter time.Duration `koanf:"max_conn_lifetime_jitter"`
	// MaxConnIdleTime 为空闲连接的最长保留时间，默认 30m。
	MaxConnIdleTime time.Duration `koanf:"max_conn_idle_time"`
	// HealthCheckPeriod 为后台检查空闲连接的周期，默认 1m。
	HealthCheckPeriod time.Duration `koanf:"health_check_period"`
	// ConnectTimeout 为建立单个连接的超时，默认 5s。
	ConnectTimeout time.Duration `koanf:"connect_timeout"`
	// StatementTimeout 为 statement_timeout，经启动参数下发；默认 0 表示不下发，沿用 ALTER ROLE 设置
	// （PG-42，PgBouncer 事务池默认拒绝未在 track_extra_parameters 中登记的启动参数）。
	// 直连主库需要连接级覆盖时显式设置（见 DefaultMigrateConfig）。
	StatementTimeout time.Duration `koanf:"statement_timeout"`
	// LockTimeout 为 lock_timeout，规则同 StatementTimeout。
	LockTimeout time.Duration `koanf:"lock_timeout"`
	// IdleInTxTimeout 为 idle_in_transaction_session_timeout，规则同 StatementTimeout。
	IdleInTxTimeout time.Duration `koanf:"idle_in_tx_timeout"`
	// QueryExecMode 为查询执行模式：cache_statement（默认）| cache_describe | describe_exec | exec | simple_protocol。
	QueryExecMode string `koanf:"query_exec_mode"`
	// TxMaxRetries 为 InTx 遇到 40001 / 40P01 时的最大重试次数（不含首次），取值 0～10，默认 3。
	TxMaxRetries int `koanf:"tx_max_retries"`
	// TxRetryBaseDelay 为首次重试前的基础退避，之后指数增长并带抖动，默认 10ms。
	TxRetryBaseDelay time.Duration `koanf:"tx_retry_base_delay"`
	// TxRetryMaxDelay 为单次退避上限，默认 500ms。
	TxRetryMaxDelay time.Duration `koanf:"tx_retry_max_delay"`
	// AllowPlatform 为 true 时允许 AsPlatform 平台模式，只能用于以 <svc>_platform 账号连接的连接池（PG-28）。
	AllowPlatform bool `koanf:"allow_platform"`
}

// namedDuration 是带名称的时长，用于按固定顺序校验与输出。
type namedDuration struct {
	name  string
	value time.Duration
}

// DefaultConfig 返回运行时默认配置，dsn 需由服务配置覆盖。
// 运行时连接按 PG-05 经 PgBouncer 事务池接入，三类超时默认置 0 不下发启动参数，沿用 ALTER ROLE 设置（PG-42）；
// 直连主库需要连接级超时覆盖时显式配置（见 DefaultMigrateConfig）。
func DefaultConfig(applicationName string) Config {
	return Config{
		ApplicationName:       applicationName,
		MaxConns:              20,
		MaxConnLifetime:       time.Hour,
		MaxConnLifetimeJitter: 5 * time.Minute,
		MaxConnIdleTime:       30 * time.Minute,
		HealthCheckPeriod:     time.Minute,
		ConnectTimeout:        5 * time.Second,
		QueryExecMode:         QueryExecModeCacheStatement,
		TxMaxRetries:          3,
		TxRetryBaseDelay:      10 * time.Millisecond,
		TxRetryMaxDelay:       500 * time.Millisecond,
	}
}

// Validate 校验配置，返回全部问题。
func (c Config) Validate() error {
	var errs []error
	if c.DSN == "" {
		errs = append(errs, errors.New("db.dsn 不能为空"))
	} else if _, err := pgx.ParseConfig(c.DSN); err != nil {
		// 解析错误可能回显连接串，因此不包装原始错误，避免口令进入日志。
		errs = append(errs, errors.New("db.dsn 格式非法"))
	}
	if c.MaxConns < 1 || c.MaxConns > maxPoolConns {
		errs = append(errs, fmt.Errorf("db.max_conns 取值 1～%d，实际为 %d", maxPoolConns, c.MaxConns))
	}
	if c.MinConns < 0 || c.MinConns > c.MaxConns {
		errs = append(errs, fmt.Errorf("db.min_conns 取值 0～max_conns，实际为 %d", c.MinConns))
	}
	for _, d := range []namedDuration{
		{"max_conn_lifetime", c.MaxConnLifetime},
		{"max_conn_lifetime_jitter", c.MaxConnLifetimeJitter},
		{"max_conn_idle_time", c.MaxConnIdleTime},
		{"health_check_period", c.HealthCheckPeriod},
		{"connect_timeout", c.ConnectTimeout},
		{"statement_timeout", c.StatementTimeout},
		{"lock_timeout", c.LockTimeout},
		{"idle_in_tx_timeout", c.IdleInTxTimeout},
	} {
		if d.value < 0 {
			errs = append(errs, fmt.Errorf("db.%s 不能为负", d.name))
		}
	}
	if _, err := parseQueryExecMode(c.QueryExecMode); err != nil {
		errs = append(errs, err)
	}
	if c.TxMaxRetries < 0 || c.TxMaxRetries > maxTxRetries {
		errs = append(errs, fmt.Errorf("db.tx_max_retries 取值 0～%d，实际为 %d", maxTxRetries, c.TxMaxRetries))
	}
	if c.TxMaxRetries > 0 && (c.TxRetryBaseDelay < minRetryDelay || c.TxRetryMaxDelay < c.TxRetryBaseDelay) {
		errs = append(errs, errors.New("db.tx_retry_base_delay 至少 1ms，且 tx_retry_max_delay 不小于 tx_retry_base_delay"))
	}
	return errors.Join(errs...)
}

// parseQueryExecMode 把配置字符串转换为 pgx 的查询执行模式；空串视为默认值。
func parseQueryExecMode(s string) (pgx.QueryExecMode, error) {
	switch s {
	case "", QueryExecModeCacheStatement:
		return pgx.QueryExecModeCacheStatement, nil
	case QueryExecModeCacheDescribe:
		return pgx.QueryExecModeCacheDescribe, nil
	case QueryExecModeDescribeExec:
		return pgx.QueryExecModeDescribeExec, nil
	case QueryExecModeExec:
		return pgx.QueryExecModeExec, nil
	case QueryExecModeSimpleProtocol:
		return pgx.QueryExecModeSimpleProtocol, nil
	default:
		return 0, fmt.Errorf("db.query_exec_mode 取值非法：%q", s)
	}
}

// runtimeParams 返回经启动参数下发的会话参数；值为 0 的超时不下发。
func (c Config) runtimeParams() map[string]string {
	params := make(map[string]string, 4)
	if c.ApplicationName != "" {
		params["application_name"] = c.ApplicationName
	}
	for _, d := range []namedDuration{
		{"statement_timeout", c.StatementTimeout},
		{"lock_timeout", c.LockTimeout},
		{"idle_in_transaction_session_timeout", c.IdleInTxTimeout},
	} {
		if d.value > 0 {
			params[d.name] = strconv.FormatInt(d.value.Milliseconds(), 10)
		}
	}
	return params
}

// poolConfig 根据配置构造 pgxpool 配置（不含追踪器）。
func (c Config) poolConfig() (*pgxpool.Config, error) {
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("db: 配置非法: %w", err)
	}
	pc, err := pgxpool.ParseConfig(c.DSN)
	if err != nil {
		return nil, errors.New("db: 解析 dsn 失败")
	}
	mode, _ := parseQueryExecMode(c.QueryExecMode) // 已在 Validate 中校验
	pc.MaxConns = c.MaxConns
	pc.MinConns = c.MinConns
	if c.MaxConnLifetime > 0 {
		pc.MaxConnLifetime = c.MaxConnLifetime
	}
	pc.MaxConnLifetimeJitter = c.MaxConnLifetimeJitter
	if c.MaxConnIdleTime > 0 {
		pc.MaxConnIdleTime = c.MaxConnIdleTime
	}
	if c.HealthCheckPeriod > 0 {
		pc.HealthCheckPeriod = c.HealthCheckPeriod
	}
	cc := pc.ConnConfig
	if c.ConnectTimeout > 0 {
		cc.ConnectTimeout = c.ConnectTimeout
	}
	if c.Password != "" {
		cc.Password = c.Password
	}
	for k, v := range c.runtimeParams() {
		cc.RuntimeParams[k] = v
	}
	cc.DefaultQueryExecMode = mode
	return pc, nil
}
