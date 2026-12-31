// Package conf 管理 MQTT 接入节点的配置、容量约束与生产凭据检查。
package conf

import (
	"fmt"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// Name 是接入服务身份。
const Name = "connector"

// EnvPrefix 是配置环境变量前缀。
const EnvPrefix = "IOT_CONNECTOR_"

// Config 包含节点的独立配置。
type Config struct {
	App            app.Config           `koanf:"app"`
	Units          []string             `koanf:"units"`
	Node           Node                 `koanf:"node"`
	MQTT           MQTT                 `koanf:"mqtt"`
	Uplink         Uplink               `koanf:"uplink"`
	ConnEvents     ConnEvents           `koanf:"conn_events"`
	Downlink       Downlink             `koanf:"downlink"`
	Registry       Registry             `koanf:"registry"`
	Reaper         Reaper               `koanf:"reaper"`
	AuthCache      AuthCache            `koanf:"auth_cache"`
	TenantState    TenantState          `koanf:"tenant_state"`
	X509           X509                 `koanf:"x509"`
	Admission      Admission            `koanf:"admission"`
	Trace          Trace                `koanf:"trace"`
	Drain          Drain                `koanf:"drain"`
	GRPC           grpcx.ServerConfig   `koanf:"grpc"`
	IAM            grpcx.ClientConfig   `koanf:"iam"`
	Device         grpcx.ClientConfig   `koanf:"device"`
	Product        grpcx.ClientConfig   `koanf:"product"`
	PKI            grpcx.ClientConfig   `koanf:"pki"`
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	ServiceToken   ServiceTokenConfig   `koanf:"service_token"`
	Cache          cache.Config         `koanf:"cache"`
	NATS           mq.Config            `koanf:"nats"`
	NATSSigning    NATSSigning          `koanf:"nats_signing"`
	Leader         leader.Config        `koanf:"leader"`
	Telemetry      Telemetry            `koanf:"telemetry"`
}

// Node 控制节点标识和租约续期。每次启动时再为节点名追加六位随机后缀。
type Node struct {
	Name          string        `koanf:"name"`
	LeaseTTL      time.Duration `koanf:"lease_ttl"`
	RenewInterval time.Duration `koanf:"renew_interval"`
}

// MQTT 为设备监听、准入及协商上限。地址为空时关闭相应监听器。
type MQTT struct {
	TCPAddr            string        `koanf:"tcp_addr"`
	TLSAddr            string        `koanf:"tls_addr"`
	WSAddr             string        `koanf:"ws_addr"`
	WSSAddr            string        `koanf:"wss_addr"`
	WS                 WS            `koanf:"ws"`
	TLS                TLS           `koanf:"tls"`
	ProxyProtocol      ProxyProtocol `koanf:"proxy_protocol"`
	MaxConnections     int           `koanf:"max_connections"`
	MaxPendingConnects int           `koanf:"max_pending_connects"`
	ConnectTimeout     time.Duration `koanf:"connect_timeout"`
	SessionWait        time.Duration `koanf:"session_wait"`
	MaxPacketBytes     int           `koanf:"max_packet_bytes"`
	ReceiveMaximum     int           `koanf:"receive_maximum"`
	MaxSubscriptions   int           `koanf:"max_subscriptions"`
	WriteQueue         int           `koanf:"write_queue"`
}

// WS 是升级请求的来源白名单。
type WS struct {
	AllowedOrigins []string `koanf:"allowed_origins"`
}

// TLS 指定服务端证书、密钥及客户端证书信任链文件，支持热更新。
type TLS struct {
	CertPath     string `koanf:"cert_path"`
	KeyPath      string `koanf:"key_path" secret:"file"`
	ClientCAPath string `koanf:"client_ca_path" secret:"ca"`
}

// ProxyProtocol 限制哪些转发器可声明来源地址。
type ProxyProtocol struct {
	Mode         string   `koanf:"mode"`
	TrustedCIDRs []string `koanf:"trusted_cidrs"`
}

// Uplink 为上行重试、分区停顿与在途名额。
type Uplink struct {
	CommitTimeout         time.Duration `koanf:"commit_timeout"`
	AttemptTimeout        time.Duration `koanf:"attempt_timeout"`
	RetryBackoff          time.Duration `koanf:"retry_backoff"`
	InflightPerConnection int           `koanf:"inflight_per_connection"`
	InflightPerNode       int           `koanf:"inflight_per_node"`
	QoS0Inflight          int           `koanf:"qos0_inflight"`
	StallAfter            time.Duration `koanf:"stall_after"`
}

// Telemetry 决定是否接入遥测日志。启用后各分区是否写入由 iot_telemetry 中的开关决定，切换不需要重启。
type Telemetry struct {
	Enabled bool `koanf:"enabled"`
}

// ConnEvents 为连接事件总速率和各分区准入的高低水位。
type ConnEvents struct {
	TotalRate   int `koanf:"total_rate"`
	DrainRate   int `koanf:"drain_rate"` // 计划摘流时本节点的离线速率下限，0 表示沿用均分。
	Inflight    int `koanf:"inflight"`
	PendingHigh int `koanf:"pending_high"`
	PendingLow  int `koanf:"pending_low"`
}

// Downlink 为单连接发送限制和广播隔离的并发数。
type Downlink struct {
	Inflight         int `koanf:"inflight"`
	Rate             int `koanf:"rate"`
	Workers          int `koanf:"workers"`
	BroadcastWorkers int `koanf:"broadcast_workers"`
}

// Registry 为会话注册表的操作时限与持久化要求。
type Registry struct {
	ReconcileInterval time.Duration `koanf:"reconcile_interval"`
	KickTimeout       time.Duration `koanf:"kick_timeout"`
	OpTimeout         time.Duration `koanf:"op_timeout"`
	WaitReplicas      int           `koanf:"wait_replicas"`
	WaitAOFTimeout    time.Duration `koanf:"waitaof_timeout"`
}

// Reaper 为宕机节点会话回收的周期与限额。
type Reaper struct {
	Interval time.Duration `koanf:"interval"`
	Rate     int           `koanf:"rate"`
	Inflight int           `koanf:"inflight"`
}

// AuthCache 配置设备上下文的缓存及主动复核，正缓存容量由连接上限确定。
type AuthCache struct {
	TTL                time.Duration `koanf:"ttl"`
	NegativeTTL        time.Duration `koanf:"negative_ttl"`
	MaxNegativeEntries int           `koanf:"max_negative_entries"`
	RecheckRate        int           `koanf:"recheck_rate"`
}

// TenantState 为租户状态对账和事件版本跳变阈值。
type TenantState struct {
	ResyncInterval time.Duration `koanf:"resync_interval"`
	MaxVersionJump int64         `koanf:"max_version_jump"`
}

// X509 为证书绑定缓存、吊销列表刷新周期和回源速率上限。
type X509 struct {
	BindingTTL  time.Duration `koanf:"binding_ttl"`
	CRLInterval time.Duration `koanf:"crl_interval"`
	RecheckRate int           `koanf:"recheck_rate"`
}

// Admission 为认证前后互相独立的限速规则与黑名单配置。
type Admission struct {
	AcceptRate         ratelimit.Limit `koanf:"accept_rate"`
	IP                 ratelimit.Limit `koanf:"ip"`
	AuthFailures       ratelimit.Limit `koanf:"auth_failures"`
	DeviceConnect      ratelimit.Limit `koanf:"device_connect"`
	TenantConnect      ratelimit.Limit `koanf:"tenant_connect"`
	Resolve            ratelimit.Limit `koanf:"resolve"`
	ResolvePerProduct  ratelimit.Limit `koanf:"resolve_per_product"`
	Uplink             ratelimit.Limit `koanf:"uplink"`
	UplinkBytes        ratelimit.Limit `koanf:"uplink_bytes"`
	GatewayUplink      ratelimit.Limit `koanf:"gateway_uplink"`
	GatewayUplinkBytes ratelimit.Limit `koanf:"gateway_uplink_bytes"`
	BlocklistPath      string          `koanf:"blocklist_path"`
	BlocklistInterval  time.Duration   `koanf:"blocklist_interval"`
}

// Trace 为拒绝日志聚合周期和异步发布上限。
type Trace struct {
	Window   time.Duration `koanf:"window"`
	Inflight int           `koanf:"inflight"`
}

// Drain 指定从初始连接数计算的每秒最大断开比例。
type Drain struct {
	RatioPerSecond float64 `koanf:"ratio_per_second"`
}

// NATSSigning 为每次启动时签发节点用户令牌的受限签名材料。
type NATSSigning struct {
	Seed    string `koanf:"seed" secret:"optional"`
	Account string `koanf:"account"`
}

// ServiceKey 是一把服务身份私钥，由密钥文件注入。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// ServiceTokenConfig 指定服务令牌的签发密钥。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// PrincipalTokenConfig 是管理 RPC 的主体令牌校验配置。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
	TrustedClientInfoIssuers   []string                           `koanf:"trusted_client_info_issuers"`
}

// DefaultConfig 返回接入节点默认值，口令、证书文件与签名材料由部署时提供。
func DefaultConfig() Config {
	c := Config{
		App: app.DefaultConfig(Name), Units: []string{"mqtt"}, GRPC: grpcx.DefaultServerConfig(),
		Node: Node{LeaseTTL: 15 * time.Second, RenewInterval: 5 * time.Second},
		MQTT: MQTT{
			TCPAddr: ":1883", TLSAddr: ":8883", WSAddr: ":8083", WSSAddr: ":8084",
			ProxyProtocol: ProxyProtocol{Mode: "off"}, MaxConnections: 50000, MaxPendingConnects: 5000,
			ConnectTimeout: 10 * time.Second, SessionWait: 5 * time.Second, MaxPacketBytes: 262144,
			ReceiveMaximum: 1024, MaxSubscriptions: 100, WriteQueue: 64,
		},
		Uplink: Uplink{
			CommitTimeout: 5 * time.Second, AttemptTimeout: time.Second, RetryBackoff: 100 * time.Millisecond,
			InflightPerConnection: 256, InflightPerNode: 2048, QoS0Inflight: 512, StallAfter: 5 * time.Second,
		},
		ConnEvents: ConnEvents{TotalRate: 1700, Inflight: 512, PendingHigh: 7500, PendingLow: 6000},
		Downlink:   Downlink{Inflight: 64, Rate: 50, Workers: 16, BroadcastWorkers: 4},
		Registry: Registry{
			ReconcileInterval: 30 * time.Second, KickTimeout: 2 * time.Second, OpTimeout: 250 * time.Millisecond,
			WaitAOFTimeout: 1500 * time.Millisecond,
		},
		Reaper: Reaper{Interval: 5 * time.Second, Rate: 1700, Inflight: 512},
		AuthCache: AuthCache{
			TTL: 5 * time.Minute, NegativeTTL: 30 * time.Second,
			MaxNegativeEntries: 10000, RecheckRate: 500,
		},
		TenantState: TenantState{ResyncInterval: 5 * time.Minute, MaxVersionJump: 1000},
		X509:        X509{BindingTTL: 5 * time.Minute, CRLInterval: 5 * time.Minute, RecheckRate: 500},
		Admission:   defaultAdmission(),
		Trace:       Trace{Window: time.Minute, Inflight: 512}, Drain: Drain{RatioPerSecond: 0.01},
		Cache: cache.DefaultConfig(Name), NATS: mq.DefaultConfig(),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig: authn.DefaultPrincipalTokenConfig(), TrustedClientInfoIssuers: []string{"apigw"},
		},
		IAM: client("iam"), Product: client("product"), Device: client("device"), PKI: client("pki"),
	}
	c.App.Telemetry.SampleRatio = 0.01
	c.App.Shutdown.Timeout = 150 * time.Second
	c.Node.Name = strings.ToLower(c.App.InstanceID)
	c.Cache.Username, c.Cache.MaxRetries = Name, -1
	c.Cache.ReadTimeout, c.Cache.WriteTimeout = c.Registry.OpTimeout, c.Registry.OpTimeout
	// 重连尖峰时每节点约 4850 条命令/秒，160 条连接可承受 33 ms 的往返。
	c.Cache.PoolSize = 160
	c.NATS.Name, c.NATS.User = Name, Name
	c.NATS.AsyncPublishTimeout = c.Uplink.AttemptTimeout
	return c
}

func client(name string) grpcx.ClientConfig {
	c := grpcx.DefaultClientConfig("dns:///" + name + ":9000")
	c.Timeout = time.Second
	return c
}

func defaultAdmission() Admission {
	perSecond := func(rate, burst int) ratelimit.Limit {
		return ratelimit.Limit{Rate: rate, Burst: burst, Period: time.Second}
	}
	return Admission{
		AcceptRate: ratelimit.PerSecond(2000), IP: perSecond(100, 500),
		AuthFailures: ratelimit.PerMinute(10), DeviceConnect: ratelimit.PerMinute(10),
		TenantConnect: perSecond(1000, 5000), Resolve: perSecond(1000, 100), ResolvePerProduct: perSecond(600, 100),
		Uplink: perSecond(30, 60), UplinkBytes: perSecond(262144, 524288),
		GatewayUplink: perSecond(500, 1000), GatewayUplinkBytes: perSecond(2<<20, 4<<20),
		BlocklistInterval: 30 * time.Second,
	}
}

// IsProd 供配置加载器执行生产环境校验。
func (c Config) IsProd() bool { return c.App.IsProd() }

// SecretPolicy 禁止预发布、生产使用 Compose 固定凭据，随机生成的材料由 app 指纹清单补充。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: []string{
		"58c824e6acc5bcfd5c1bfacf2703b126f09012df9f280888c3ec3d7687bc1310", // Valkey
	}}
}

// LoadConfig 按默认值、可选 YAML、环境变量和密钥文件的顺序加载配置。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix),
		conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(&c, all...); err != nil {
		return Config{}, fmt.Errorf("connector: 加载配置: %w", err)
	}
	c.Node.Name = strings.ToLower(c.Node.Name)
	return c, nil
}
