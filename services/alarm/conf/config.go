// Package conf 提供告警服务及独立迁移作业的配置。密钥通过 *_FILE 注入。
package conf

import (
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Name 标识服务、数据库与内部调用者。
const Name = "alarm"

// EnvPrefix 是配置加载器使用的环境变量前缀。
const EnvPrefix = "IOT_ALARM_"

// Config 是单模式告警服务配置。迁移进程仅加载 Migration 子集。
type Config struct {
	Repairs        []biz.Repair          `koanf:"repairs"`
	Rollout        rollout.Config        `koanf:"rollout"`
	App            app.Config            `koanf:"app"`
	GRPC           grpcx.ServerConfig    `koanf:"grpc"`
	DB             db.Config             `koanf:"db"`
	Purge          purge.Config          `koanf:"purge"` // 告警清理专用凭据，关闭清理时可省略。
	DBPlatform     db.Config             `koanf:"db_platform"`
	DEKDB          db.Config             `koanf:"dek_db"`
	Migrate        MigrateConfig         `koanf:"migrate"`
	NATS           mq.Config             `koanf:"nats"`
	Leader         leader.Config         `koanf:"leader"`
	Outbox         outbox.RelayConfig    `koanf:"outbox"`
	KMS            crypto.KMSConfig      `koanf:"kms"`
	Envelope       crypto.EnvelopeConfig `koanf:"envelope"`
	OSS            oss.Config            `koanf:"oss"`
	PrincipalToken PrincipalTokenConfig  `koanf:"principal_token"`
	ServiceToken   ServiceTokenConfig    `koanf:"service_token"`
	Pagination     PaginationConfig      `koanf:"pagination"`
	Internal       InternalConfig        `koanf:"internal"`
	IAM            grpcx.ClientConfig    `koanf:"iam"`
	Product        grpcx.ClientConfig    `koanf:"product"`
	Device         grpcx.ClientConfig    `koanf:"device"`
	Rule           grpcx.ClientConfig    `koanf:"rule"`
	Notify         grpcx.ClientConfig    `koanf:"notify"`
	Scheduler      grpcx.ClientConfig    `koanf:"scheduler"`
	Grant          GrantConfig           `koanf:"grant"`
	Worker         WorkerConfig          `koanf:"worker"`
	Signal         SignalConfig          `koanf:"signal"`
	Timer          TimerConfig           `koanf:"timer"`
	Storm          StormConfig           `koanf:"storm"`
	Quota          QuotaConfig           `koanf:"quota"`
	Export         ExportConfig          `koanf:"export"`
	Retention      RetentionConfig       `koanf:"retention"`
	Features       Features              `koanf:"features"`
}

// MigrateConfig 仅供独立的迁移和每日分区作业连接主库。
type MigrateConfig struct {
	db.Config    `koanf:",squash"`
	AppRole      string `koanf:"app_role"`
	PlatformRole string `koanf:"platform_role"`
}

// PrincipalTokenConfig 是按签发者约束的入站验证配置。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
}

// ServiceKey 是按 kid 登记的出站签名材料。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// ServiceTokenConfig 禁止为出站调用转发任何北向令牌。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// KeySet 解析全部已登记的密钥并核对生效版本。
func (c ServiceTokenConfig) KeySet() (*authn.KeySet, error) {
	if c.Active == "" {
		return nil, errors.New("alarm: 缺少生效的服务签名密钥标识")
	}
	opts := authn.KeySetConfig{Active: c.Active}
	for _, name := range slices.Sorted(maps.Keys(c.Keys)) {
		opts.Keys = append(opts.Keys, authn.KeyConfig{ID: name, PrivateKey: c.Keys[name].PrivateKey})
	}
	return authn.NewKeySetFromConfig(opts)
}

// InternalConfig 限制内部权限与调用者的组合。
type InternalConfig struct {
	Callers map[string][]string `koanf:"callers"`
}

// PaginationConfig 允许轮换期内使用前一把分页密钥。
type PaginationConfig struct {
	Key         string `koanf:"key" secret:"min=32"`
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// GrantConfig 限制一次授权的有效窗口和派发期限。
type GrantConfig struct {
	RenewInterval time.Duration `koanf:"renew_interval"`
	MaxAge        time.Duration `koanf:"max_age"`
	DispatchTTL   time.Duration `koanf:"dispatch_ttl"`
}

// WorkerConfig 是各副本共用的领取边界和轮询间隔。
type WorkerConfig struct {
	ClaimSize int           `koanf:"claim_size"`
	Lease     time.Duration `koanf:"lease"`
	IdlePoll  time.Duration `koanf:"idle_poll"`
}

// SignalConfig 为信号暂存和缺号补查提供独立限制。
type SignalConfig struct {
	MaxBytes            int           `koanf:"max_bytes"`
	MaxGapPerKey        int           `koanf:"max_gap_per_key"`
	MaxWaitingPerTenant int           `koanf:"max_waiting_per_tenant"`
	ReconcileAfter      time.Duration `koanf:"reconcile_after"`
	ManualAfter         time.Duration `koanf:"manual_after"`
}

// TimerConfig 控制定时登记的批次和逾期宽限。
type TimerConfig struct {
	BatchSize    int           `koanf:"batch_size"`
	OverdueGrace time.Duration `koanf:"overdue_grace"`
}

// StormConfig 是新草稿采用的风暴窗口和单组成员上限。
type StormConfig struct {
	Window     time.Duration `koanf:"window"`
	Threshold  int32         `koanf:"threshold"`
	MaxMembers int32         `koanf:"max_members"`
}

// QuotaConfig 是单租户策略、覆盖与导出配额。
type QuotaConfig struct {
	Policies           int `koanf:"policies"`
	OverridesPerPolicy int `koanf:"overrides_per_policy"`
	ActiveExports      int `koanf:"active_exports"`
	ExportsPerDay      int `koanf:"exports_per_day"`
}

// ExportConfig 限制单个任务的结果行数。
type ExportConfig struct {
	MaxRows int `koanf:"max_rows"`
}

// RetentionConfig 以天为单位配置可回收记录的保留期限，未决和仍被引用的行另行保护。
type RetentionConfig struct {
	Records  int `koanf:"records"`
	Signals  int `koanf:"signals"`
	Schedule int `koanf:"schedule"`
	Changes  int `koanf:"changes"`
}

// Features 只控制新增授权、通知和导出。既有结果仍可读取、收敛。
type Features struct {
	Publish bool `koanf:"publish"`
	Notify  bool `koanf:"notify"`
	Export  bool `koanf:"export"`
}

func callers() map[string][]string {
	return map[string][]string{
		"rule":   {"alarm:instanceChange:read", "alarm:signalTarget:read", "alarm:signal:apply", "alarm:signal:read"},
		"notify": {"alarm:onCallGroup:resolve", "alarm:notification:check"},
	}
}

func peer(name string) grpcx.ClientConfig {
	c := grpcx.DefaultClientConfig("dns:///" + name + ":9000")
	c.Timeout = 2 * time.Second
	c.MaxAttempts = 1
	return c
}

// DefaultConfig 不默认启用业务写出，不内置地址之外的任何凭据。
func DefaultConfig() Config {
	c := Config{
		App: app.DefaultConfig(Name), GRPC: grpcx.DefaultServerConfig(),
		DB: db.DefaultConfig(Name), DBPlatform: db.DefaultConfig(Name + "-platform"),
		DEKDB: db.DefaultConfig(Name + "-dek"),
		Migrate: MigrateConfig{
			Config: db.DefaultMigrateConfig(Name), AppRole: "alarm_app",
			PlatformRole: "alarm_platform",
		},
		NATS: mq.DefaultConfig(), Outbox: outbox.RelayConfig{
			BatchSize: 500, Retention: 7 * 24 * time.Hour,
			InboxRetention: 30 * 24 * time.Hour, CleanupBatch: 1000,
		},
		KMS: crypto.DefaultKMSConfig(), Envelope: crypto.DefaultEnvelopeConfig(), OSS: oss.DefaultConfig(),
		PrincipalToken: PrincipalTokenConfig{PrincipalTokenConfig: authn.DefaultPrincipalTokenConfig()},
		Internal:       InternalConfig{Callers: callers()},
		IAM:            peer("iam"), Product: peer("product"), Device: peer("device"),
		Rule: peer("rule-eval"), Notify: peer("notify-api"), Scheduler: peer("scheduler"),
		Worker: WorkerConfig{ClaimSize: 100, Lease: 15 * time.Second, IdlePoll: 200 * time.Millisecond},
		Grant:  GrantConfig{RenewInterval: 2 * time.Second, MaxAge: 5 * time.Second, DispatchTTL: time.Second},
		Signal: SignalConfig{
			MaxBytes: 16 << 10, MaxGapPerKey: 128, MaxWaitingPerTenant: 10000,
			ReconcileAfter: 2 * time.Second, ManualAfter: 24 * time.Hour,
		},
		Timer:     TimerConfig{BatchSize: 500, OverdueGrace: 5 * time.Second},
		Storm:     StormConfig{Window: 20 * time.Second, Threshold: 20, MaxMembers: 1000},
		Quota:     QuotaConfig{Policies: 1000, OverridesPerPolicy: 500, ActiveExports: 3, ExportsPerDay: 20},
		Export:    ExportConfig{MaxRows: 100000},
		Retention: RetentionConfig{Records: 180, Signals: 30, Schedule: 90, Changes: 30},
	}
	c.App.Shutdown.Timeout = 120 * time.Second
	c.Rule.Timeout = 5 * time.Second
	c.NATS.Name, c.NATS.User = Name, Name
	c.DB.MaxConns, c.DBPlatform.MaxConns, c.DEKDB.MaxConns = 24, 4, 2
	c.DBPlatform.AllowPlatform = true
	return c
}

// IsProd 决定是否强制生产密钥与证书保护。
func (c Config) IsProd() bool { return c.App.IsProd() }
