// Package config 定义 iotctl 的配置（configuration.md）：结构体默认值 → YAML（--config）→
// IOT_IOTCTL_ 环境变量（__ 表示层级）→ *_FILE secret 文件。env 为 staging 或 prod 时 pkg/conf 自动执行密钥检查，
// 拒绝默认值与弱口令（SEC-05）。
//
// 各子命令只校验自己用到的配置段（例如 kek init 不需要 TDengine 配置），全局 Validate 只检查 env。
package config

import (
	"errors"
	"fmt"

	"github.com/linxin2429/Starling/apps/iotctl/internal/healthcheck"
	"github.com/linxin2429/Starling/apps/iotctl/internal/migrate"
	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/apps/iotctl/internal/outboxops"
	"github.com/linxin2429/Starling/apps/iotctl/internal/pginit"
	"github.com/linxin2429/Starling/apps/iotctl/internal/tdinit"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_IOTCTL_"

// DefaultFile 是默认配置文件路径（不存在时只使用默认值与环境变量）。
const DefaultFile = "/etc/iot/iotctl.yaml"

// 运行环境。
const (
	EnvDev     = "dev"
	EnvTest    = "test"
	EnvStaging = "staging"
	EnvProd    = "prod"
)

// Config 是 iotctl 的配置。
type Config struct {
	// Env 为运行环境：dev | test | staging | prod。prod 时禁止本地 KEK 并执行密钥检查。
	Env string `koanf:"env"`
	// DevSecretSHA256 为部署时追加的开发材料指纹清单，由 *_FILE 注入。
	DevSecretSHA256 conf.Fingerprints `koanf:"dev_secret_sha256"`
	// KMS 为 KEK 提供方配置（与服务的 kms 配置段相同）。
	KMS crypto.KMSConfig `koanf:"kms"`
	// PG 为 pg init 的管理连接和角色凭据（PG-04）。
	PG pginit.Config `koanf:"pg"`
	// Outbox 仅供隔离事件恢复使用，必须是对应服务的受限 app 账号。
	Outbox outboxops.Config `koanf:"outbox"`
	// TDengine 为 TDengine 管理连接（root 账号，TD-52），用于 tdengine 子命令。
	TDengine tdx.Config `koanf:"tdengine"`
	// TDAccounts 是 tdengine accounts 专用的业务账号凭据和传输设置（TD-52 至 TD-55）。
	TDAccounts tdinit.AccountConfig `koanf:"td_accounts"`
	// NATS 为 NATS 管理连接（iotctl 账号，可创建 stream 与 KV bucket），用于 nats 子命令；
	// 口令经 IOT_IOTCTL_NATS__PASSWORD（或 _FILE）注入。
	NATS mq.Config `koanf:"nats"`
	// P3 为上行基线、执行归档、转发与通知的部署清单。
	P3 natsinit.P3Plan `koanf:"p3"`
	// Telemetry 为遥测日志的建流开关与容量，默认不建。
	Telemetry natsinit.TelemetryPlan `koanf:"telemetry"`
	// StreamBudgetBytes 是每份副本中全部业务流的预算，不包含选主 KV 与存储开销。
	StreamBudgetBytes int64 `koanf:"stream_budget_bytes"`
	// DomainMaxBytes 为领域事件的容量上限。
	DomainMaxBytes int64 `koanf:"domain_max_bytes"`
	// AuditMaxBytes 为业务审计的容量上限。
	AuditMaxBytes int64 `koanf:"audit_max_bytes"`
	// DLQMaxBytes 为死信的容量上限。
	DLQMaxBytes int64 `koanf:"dlq_max_bytes"`
	// TasksMaxBytes 为内部任务的容量上限。
	TasksMaxBytes int64 `koanf:"tasks_max_bytes"`
	// EventsMaxBytes 为每个 EVENTS 分区的容量上限（MQ-10）。
	EventsMaxBytes int64 `koanf:"events_max_bytes"`
	// UplinkMaxBytes 是每个上行分区的容量，真实与模拟上行共用。
	UplinkMaxBytes int64 `koanf:"uplink_max_bytes"`
	// TraceMaxBytes 是每个追踪分区的容量。
	TraceMaxBytes int64 `koanf:"trace_max_bytes"`
	// TimersMaxBytes 是定时器到期消息的容量。
	TimersMaxBytes int64 `koanf:"timers_max_bytes"`
	// ScriptRetryMaxBytes 是各脚本池共用的重试容量。
	ScriptRetryMaxBytes int64 `koanf:"script_retry_max_bytes"`
	// Health 为 health 子命令的探测目标。
	Health healthcheck.Config `koanf:"health"`
	// Migrate 为 migrate 子命令的透传配置。
	Migrate migrate.Config `koanf:"migrate"`
}

// Default 返回默认配置。
func Default() Config {
	natsCfg := mq.DefaultConfig()
	natsCfg.Name = "iotctl"
	return Config{
		Env:                 EnvDev,
		KMS:                 crypto.DefaultKMSConfig(),
		TDengine:            tdx.DefaultConfig(),
		NATS:                natsCfg,
		P3:                  natsinit.DefaultP3Plan(),
		Telemetry:           natsinit.DefaultTelemetryPlan(),
		StreamBudgetBytes:   20 << 30,
		DomainMaxBytes:      2 << 30,
		AuditMaxBytes:       2560 << 20,
		DLQMaxBytes:         512 << 20,
		TasksMaxBytes:       512 << 20,
		EventsMaxBytes:      512 << 20,
		UplinkMaxBytes:      32 << 20,
		TraceMaxBytes:       16 << 20,
		TimersMaxBytes:      32 << 20,
		ScriptRetryMaxBytes: 64 << 20,
		Health:              healthcheck.DefaultConfig(),
	}
}

// IsProd 实现 conf.Environment。
func (c Config) IsProd() bool { return c.Env == EnvProd }

// StrictSecrets 表示预发布和生产环境均应拒绝开发凭据。
func (c Config) StrictSecrets() bool { return c.Env == EnvStaging || c.IsProd() }

// Validate 校验全局配置。
func (c Config) Validate() error {
	switch c.Env {
	case EnvDev, EnvTest, EnvStaging, EnvProd:
		return nil
	default:
		return fmt.Errorf("env 取值非法：%q（应为 dev/test/staging/prod）", c.Env)
	}
}

// Load 加载配置。explicit 为 true 表示用户显式指定了文件，此时文件不存在即报错。
func Load(path string, explicit bool, environ func() []string) (Config, error) {
	cfg := Default()
	opts := []conf.Option{conf.WithEnvPrefix(EnvPrefix)}
	if environ != nil {
		opts = append(opts, conf.WithEnviron(environ))
	}
	if explicit {
		opts = append(opts, conf.WithFile(path))
	} else {
		opts = append(opts, conf.WithOptionalFile(path))
	}
	if err := conf.Load(&cfg, opts...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ErrLocalKEKInProd 表示生产环境配置了本地 KEK。
var ErrLocalKEKInProd = errors.New("生产环境禁止使用本地 KEK（kms.provider=local），请配置 OpenBao / Vault Transit")
