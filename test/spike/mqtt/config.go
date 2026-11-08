package mqttspike

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

// CommitMode 是 QoS1 / QoS2 上行写入 JetStream 的方式。
type CommitMode string

// 提交方式。
const (
	// CommitNone 不写 JetStream，mochi 收到报文即回 PUBACK（基线，只用于基准对照）。
	CommitNone CommitMode = "none"
	// CommitNoWait 异步发布、不等待 PubAck 即回 PUBACK：PUBACK 不代表已持久化，节点崩溃会丢消息。
	CommitNoWait CommitMode = "nowait"
	// CommitSync 在 OnPublish 钩子中同步等待 PubAck（超时内以同一 Nats-Msg-Id 重试）后才回 PUBACK。
	CommitSync CommitMode = "sync"
	// CommitPipelined 为批量异步：钩子异步发布后立即返回，PubAck 到达后按接收顺序自行写出 PUBACK，
	// 单连接可以有多条在途报文（只用于 QoS1，QoS2 退化为 CommitSync）。
	CommitPipelined CommitMode = "pipelined"
)

// FailurePolicy 是上行无法提交（JetStream 超时、不可用、流满）时的处理方式。
type FailurePolicy string

// 失败策略。
const (
	// FailNack 为协议规范 4.8 节的做法：MQTT 5 回 PUBACK / PUBREC 0x83，MQTT 3.1.1 断开连接。
	FailNack FailurePolicy = "nack"
	// FailWithhold 不回任何确认、保持连接，只用于验证「不回 PUBACK、等设备重发」这一假设。
	FailWithhold FailurePolicy = "withhold"
)

// MsgIDMode 是 Nats-Msg-Id 的取值方式。
type MsgIDMode string

// Nats-Msg-Id 取值方式。
const (
	// MsgIDMid 取本次接收生成的 mid（UUIDv7，与 ce-id 相同，设计文档 §5.8 的约定）：
	// 只对接入节点自身的重试去重，设备重发的报文会得到新的 mid。
	MsgIDMid MsgIDMode = "mid"
	// MsgIDContent 取「设备 ID + Topic + 报文」的 SHA-256 摘要：设备在去重窗口内原样重发的报文也被
	// JetStream 去重（对照方案）。
	MsgIDContent MsgIDMode = "content"
)

// 配置缺省值。
const (
	DefaultAddr              = "127.0.0.1:0"
	DefaultPartitions        = 2
	DefaultCommitTimeout     = 5 * time.Second
	DefaultAttemptTimeout    = time.Second
	DefaultRetryBackoff      = 100 * time.Millisecond
	DefaultMaxPending        = 256
	DefaultKickTimeout       = 2 * time.Second
	DefaultReconcileInterval = 30 * time.Second
	DefaultReceiveMaximum    = 1024
	// sysTopicInterval 是 $SYS 主题的发布间隔：mochi v2.7.9 无法关闭 $SYS 发布（0 会被改为缺省 1 秒），
	// 只能设成极大值，启动时仍会发布一次（无订阅者，没有实际流量）。
	sysTopicInterval = 1 << 30
)

// nodePattern 是节点 ID 的格式：节点 ID 是 NATS subject 的一个 token（MQ-13）。
var nodePattern = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)

// ErrInvalidConfig 表示节点配置不合法。
var ErrInvalidConfig = errors.New("mqttspike: 配置不合法")

// Config 是接入节点原型的配置。
type Config struct {
	// Node 为节点 ID，只含小写字母、数字、_ 与 -；用于 iot.node.{node}.ctl 与 iot.down.{node}。
	Node string
	// Addr 为 MQTT 监听地址，默认 127.0.0.1:0（随机端口）。
	Addr string
	// Partitions 为 UPLINK 分区数 P，默认 2。
	Partitions int
	// Commit 为提交方式，默认 CommitSync。
	Commit CommitMode
	// Failure 为失败策略，默认 FailNack。
	Failure FailurePolicy
	// MsgID 为 Nats-Msg-Id 取值方式，默认 MsgIDMid。
	MsgID MsgIDMode
	// CommitTimeout 为单条上行提交的总时限（含重试），默认 5s。
	CommitTimeout time.Duration
	// AttemptTimeout 为单次 JetStream 发布等待 PubAck 的时限，默认 1s。
	AttemptTimeout time.Duration
	// RetryBackoff 为提交重试的间隔，默认 100ms。
	RetryBackoff time.Duration
	// MaxPending 为 CommitPipelined 下单连接的在途上限，默认 256，不超过 ReceiveMaximum。
	MaxPending int
	// KickTimeout 为跨节点踢线请求等待应答的时限，默认 2s；超时后由对账兜底。
	KickTimeout time.Duration
	// ReconcileInterval 为本地会话与注册表对账的间隔，默认 30s；小于 0 表示不启动对账协程。
	ReconcileInterval time.Duration
	// ReceiveMaximum 为服务端 Receive Maximum（MQTT 5 CONNACK 通告），默认 1024。
	ReceiveMaximum uint16
	// DisableCollisionGuard 为 true 时关闭报文标识符冲突的钩子规避，用于复现 mochi v2.7.9 的问题。
	DisableCollisionGuard bool
}

// withDefaults 返回填充缺省值后的配置。
func (c Config) withDefaults() Config {
	if c.Addr == "" {
		c.Addr = DefaultAddr
	}
	if c.Partitions == 0 {
		c.Partitions = DefaultPartitions
	}
	if c.Commit == "" {
		c.Commit = CommitSync
	}
	if c.Failure == "" {
		c.Failure = FailNack
	}
	if c.MsgID == "" {
		c.MsgID = MsgIDMid
	}
	c.CommitTimeout = durationOr(c.CommitTimeout, DefaultCommitTimeout)
	c.AttemptTimeout = durationOr(c.AttemptTimeout, DefaultAttemptTimeout)
	c.RetryBackoff = durationOr(c.RetryBackoff, DefaultRetryBackoff)
	c.KickTimeout = durationOr(c.KickTimeout, DefaultKickTimeout)
	c.ReconcileInterval = durationOr(c.ReconcileInterval, DefaultReconcileInterval)
	if c.ReceiveMaximum == 0 {
		c.ReceiveMaximum = DefaultReceiveMaximum
	}
	if c.MaxPending == 0 {
		c.MaxPending = min(DefaultMaxPending, int(c.ReceiveMaximum))
	}
	return c
}

func durationOr(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// validate 校验填充缺省值后的配置。
func (c Config) validate() error {
	var errs []error
	if !nodePattern.MatchString(c.Node) {
		errs = append(errs, fmt.Errorf("node %q 只能包含小写字母、数字、_ 与 -", c.Node))
	}
	errs = append(errs, c.validateModes()...)
	if c.Partitions < 1 || c.Partitions > 1024 {
		errs = append(errs, fmt.Errorf("partitions %d 应在 1～1024 内", c.Partitions))
	}
	if c.CommitTimeout < 0 || c.AttemptTimeout < 0 || c.RetryBackoff < 0 || c.KickTimeout < 0 {
		errs = append(errs, errors.New("超时与间隔不能为负"))
	}
	if c.MaxPending < 1 || c.MaxPending > int(c.ReceiveMaximum) {
		errs = append(errs, fmt.Errorf("max_pending %d 应在 1～receive_maximum（%d）内", c.MaxPending, c.ReceiveMaximum))
	}
	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, errors.Join(errs...))
	}
	return nil
}

// validateModes 校验枚举类配置项。
func (c Config) validateModes() []error {
	var errs []error
	switch c.Commit {
	case CommitNone, CommitNoWait, CommitSync, CommitPipelined:
	default:
		errs = append(errs, fmt.Errorf("commit %q 不支持", c.Commit))
	}
	switch c.Failure {
	case FailNack, FailWithhold:
	default:
		errs = append(errs, fmt.Errorf("failure %q 不支持", c.Failure))
	}
	switch c.MsgID {
	case MsgIDMid, MsgIDContent:
	default:
		errs = append(errs, fmt.Errorf("msg_id %q 不支持", c.MsgID))
	}
	return errs
}
