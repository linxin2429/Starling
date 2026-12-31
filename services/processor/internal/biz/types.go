package biz

import (
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// Kind 标识上行信封的用途。SUB_LOGIN、SUB_LOGOUT 在接入层启用前也能按相同规则处理。
type Kind int32

const (
	// Publish 为设备上报或应答。
	Publish Kind = iota + 1
	// Connect 为连接建立。
	Connect
	// Disconnect 为断开。
	Disconnect
	// SubLogin 为子设备上线。
	SubLogin
	// SubLogout 为子设备下线。
	SubLogout
	// Delivered 为设备已确认的下行。
	Delivered
)

// Identity 取自接入层，任何设备报文和脚本输出都不能改写。
type Identity struct {
	TenantID, ProductID, DeviceID, GatewayID uuid.UUID
	ProductKey, DeviceName                   string
}

// Envelope 为一条已解码并核实头部的信封。Bytes 和 Headers 保留原样，供登记与转存使用。
// TraceParent 只读，由该信封派生的事件、追踪与应答共用，不含 baggage 或请求上下文。
type Envelope struct {
	Identity
	MID                                   uuid.UUID
	Kind                                  Kind
	Protocol, QoS                         int32
	Node, ConnectionID, RemoteAddr        string
	Epoch                                 int64
	ReceiveTime                           time.Time
	Topic, Reason, DownlinkMID            string
	Payload                               []byte
	Will, Simulated, InvalidSource, Retry bool
	NumDelivered                          uint64
	Bytes                                 []byte
	Headers                               map[string][]string
	TraceParent                           *trace.SpanContext
	Delivery                              *InputPosition
}

// ValidIngestIdentity 核对可信上行及其防抖载荷。会话状态写入前必须具有正代次。
func (e *Envelope) ValidIngestIdentity() bool {
	for _, id := range [...]uuid.UUID{e.MID, e.TenantID, e.ProductID, e.DeviceID} {
		if id.Version() != 7 || id.Variant() != uuid.RFC4122 {
			return false
		}
	}
	switch e.Kind {
	case Publish:
		return true
	case Connect, Disconnect, SubLogin, SubLogout:
		return !e.Simulated && e.Epoch > 0
	case Delivered:
		return !e.Simulated
	default:
		return false
	}
}

// SourcePosition 是首次 UPLINK 的不可变位置，跨脚本转存、重投与受控重放保持不变。
type SourcePosition struct {
	Epoch     string
	Partition int
	Sequence  int64
}

// InputPosition 区分原始来源和本轮实际消费的位置。Pool 为空表示本轮来自 UPLINK。
type InputPosition struct {
	SourcePosition
	PhysicalSequence int64
	Pool, Phase      string
	Digest           [32]byte
	Replay           bool
	// Detached 表示这条上报从遥测日志隔离后重放。它没有原来的处理计划，按新到达的上行处理，
	// 但原时段已登记缺口，规则资格固定为不合格。
	Detached bool
}

// Detached 判断上报是否从遥测日志隔离后重放。
func (e *Envelope) Detached() bool { return e.Delivery != nil && e.Delivery.Detached }

// ProductConfig 是判定一条信封所需的配置快照。
type ProductConfig struct {
	TenantID, ProductID                   uuid.UUID
	Revision, ModelVersion, ScriptVersion int64
	Debounce, LateThreshold               time.Duration
	Lenient, DeviceLog, Debug, NumericID  bool
	// Publishers 只包含允许发布的自定义路径，值为是否开启解析脚本。
	Publishers map[string]bool
}

// Model 区分已发布、未发布和已发布但取不到三种情形。
type Model struct {
	Validator *tsl.Validator
	Err       error
}

// Product 把同一版本的配置和物模型配对。
type Product struct {
	Config ProductConfig
	Model  Model
}

// PlanSubject 是拆分计划中实际产生输出的一台设备，按首次出现的顺序保存判定依据。
// 租户、网关与来源位置由上行信封确定。
type PlanSubject struct {
	DeviceID, ProductID           uuid.UUID
	ProductRevision, ModelVersion int64
	LateThreshold                 time.Duration
}

// Event 为待投递的标准事件。内容仅取 Points、Report、Command、State、Raw 或 Delivery 之一。
type Event struct {
	Identity
	MID                            uuid.UUID
	ReceiveTime, EventTime         time.Time
	Simulated, Backfill, Corrected bool
	TraceParent                    *trace.SpanContext
	Points                         []Point
	Dropped                        []string
	ModelVersion                   int64
	Report                         *Report
	Command                        *CommandReply
	State                          *State
	Raw                            *Raw
	Delivery                       *Delivery
	Source                         SourcePosition
	Frozen                         *FrozenEvent
}

// FrozenEvent 是已经选中并核对过的原始输出。发布方不能再根据当前产品配置编码。
type FrozenEvent struct {
	Subject string
	Headers map[string][]string
	Body    []byte
	// Retain 在异步传输期间保留原始字节，返回仅由最终回调调用的释放函数。
	Retain func() func()
}

// Point 是一个已经过物模型校验的数据点。
type Point struct {
	Identifier   string
	Value        tsl.Value
	Time         time.Time
	RuleEligible bool
}

// Report 是设备事件，参数已通过物模型校验。
type Report struct {
	ID, Level, ParamsJSON string
}

// CommandReply 保留设备应答的原始结果，归属由 command 核对。
type CommandReply struct {
	CommandMID, ID, Method string
	Code                   int32
	Message, DataJSON      string
}

// State 是一次状态变化，同一 epoch 的下线覆盖上线。
type State struct {
	Online                   bool
	Epoch                    int64
	Node, Reason, RemoteAddr string
	Protocol                 int32
}

// Raw 保留自定义 Topic 的原始报文及可选的转换结果。
type Raw struct {
	Topic       string
	Payload     []byte
	ContentJSON string
	Code        alink.Code
}

// Delivery 表示设备确认收到某条指令。
type Delivery struct {
	CommandMID, Node, ConnectionID string
	Epoch                          int64
}

// MessageTrace 是按信封统计的最终结果，Payload 已按调试开关和长度上限裁剪。
type MessageTrace struct {
	Identity
	MID                     uuid.UUID
	ReceiveTime             time.Time
	Topic, Method, ID, Node string
	TraceParent             *trace.SpanContext
	Protocol, QoS           int32
	Payload                 []byte
	PayloadSize, EventCount int
	Code                    alink.Code
	Reason                  string
	Dropped                 []string
	Latency                 time.Duration
	Simulated, Duplicate    bool
}

// Reply 是绑定原连接的系统应答。
type Reply struct {
	Identity
	Node, ConnectionID, Topic string
	TraceParent               *trace.SpanContext
	Payload                   []byte
}

// ScriptRef 限定单个租户、产品和已发布版本。
type ScriptRef struct {
	TenantID, ProductID uuid.UUID
	Version             int64
}

// ScriptInput 的 ID 为信封 mid，避免同批设备报文 id 重复。
type ScriptInput struct {
	ID, Topic string
	Data      []byte
}

// ScriptOutput 包含成功数据或设备可见错误和有限的追踪原因。
type ScriptOutput struct {
	Data   []byte
	Code   alink.Code
	Reason string
}
