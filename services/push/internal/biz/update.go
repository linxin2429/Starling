package biz

import (
	"time"
	"uuid"

	"go.opentelemetry.io/otel/trace"
)

// Kind 是可组合的更新类型位图。
type Kind uint8

// 各种设备、任务、平台和本人更新。
const (
	Property Kind = 1 << iota
	Status
	Command
	Task
	Alarm
	PlatformAlarm
	Inbox
	deviceKinds = Property | Status | Command | Alarm
)

// String 是消息和写出指标中的类型名。
func (k Kind) String() string {
	switch k {
	case Property:
		return "property"
	case Status:
		return "status"
	case Command:
		return "command"
	case Task:
		return "task"
	case Alarm:
		return "alarm"
	case PlatformAlarm:
		return "platform_alarm"
	case Inbox:
		return "inbox"
	default:
		return "unknown"
	}
}

// Frame 是只读的线路数据。SSE 在外面加 event 与 data 两行，心跳改为注释。
type Frame struct {
	Event string
	Data  []byte
}

// Update 只带分发和鉴权需要的字段。匹配后编码一次，入队时不保留原始事件或闭包。
type Update struct {
	encoded   *message
	encodeErr error
	Kind      Kind
	Device    uuid.UUID
	Recipient uuid.UUID
	Changed   time.Time
	TaskKind  TaskKind
	Creator   string
	Received  time.Time
	Origin    trace.SpanContext
	Encode    func() (Frame, error)
}

// Subscription 是客户端请求的完整订阅，设备切片在传递后不可更改。
type Subscription struct {
	ID      string
	Types   Kind
	Devices []uuid.UUID
}

// SubscriptionStatus 是一次完整的生效结果，设备缺失和越权对外表现一致。
type SubscriptionStatus struct {
	ID             string
	Active, Denied Kind
	Unavailable    []uuid.UUID
}

// SessionStatus 是连接内的会话通知或认证应答。
type SessionStatus struct {
	State            string
	Expire, Deadline time.Time
}

// DataLoss 是恢复基线读取的提示，同一个原因的多个缺口可以合并。
type DataLoss struct {
	Cause string
	Types Kind
	Start time.Time
}

// Control 同时表示应答、通知和关闭前的错误。全为零值时表示应用层心跳。
type Control struct {
	RequestID    string
	ConnectionID string
	Session      *SessionStatus
	Subscription *SubscriptionStatus
	Loss         *DataLoss
	Err          error
	Closing      bool
}

// Encoder 把本连接的控制帧编码为对应语言的线路数据。
type Encoder func(Control) (Frame, error)

// Connection 是接入时确定的只读信息，不能包含访问令牌或 Cookie。
type Connection struct {
	SSE       bool
	IP        string
	Encode    Encoder
	Handshake trace.SpanContext
}

func (c Connection) transport() string {
	if c.SSE {
		return "sse"
	}
	return "websocket"
}
