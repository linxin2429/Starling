package query

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// Kind 区分北向四种设备流水与仅供链路核对的指令流水。
type Kind int

// 流水类别。
const (
	EventLog Kind = iota + 1
	StatusLog
	MessageLog
	ConnectionLog
	CommandLog
)

// Event 是设备产生的事件。
type Event struct {
	ID, Level, Params   string
	ReceiveTime         time.Time
	Corrected, Backfill bool
}

// Status 不包含接入节点或设备来源地址。
type Status struct {
	State, Reason, Protocol string
	Epoch                   int64
}

// Message 是一条报文与其处理结果。
type Message struct {
	Topic, Method, MessageID, Reason, Node, Protocol string
	Code, PayloadSize, EventCount, QoS, DroppedCount int32
	Payload                                          []byte
	Latency                                          time.Duration
	Simulated, Duplicate                             bool
	Dropped                                          []string
}

// Connection 是连接生命周期流水及聚合后的接入拒绝记录。
type Connection struct {
	Kind, Node, RemoteAddr, Protocol, MQTTVersion, Reason, Detail, AuthMethod string
	Epoch                                                                     int64
	ReasonCode, OccurrenceCount                                               int32
	Keepalive                                                                 time.Duration
}

// Command 为指令最新已落库版本。未发生的阶段时间为零值。
type Command struct {
	Revision                                                                                        int64
	Type, Mode, State, Method, Topic, MessageID, Params, ReplyMessage, Output, ErrorReason, Creator string
	QoS, ReplyCode, Attempts                                                                        int32
	SendTime, DeliverTime, FinishTime, ExpireTime, UpdateTime                                       time.Time
}

// Entry 带有设备与完整复合主键，恰有一个非空分类。
type Entry struct {
	Kind Kind
	Cursor
	DeviceID   uuid.UUID
	Event      *Event
	Status     *Status
	Message    *Message
	Connection *Connection
	Command    *Command
}

// Filter 约束流水，MID 集合和方法条件仅供链路关联使用。
type Filter struct {
	Prefix            uuid.UUID // 用于按事件 mid 查找时间前缀相同的报文。
	KeysOnly          bool      // 可见性判断之前只读取定位键和事件数量。
	Kind              Kind
	EventID, Level    string
	FailedOnly        bool
	MIDs              []uuid.UUID
	Method, MessageID string
}

// LogRead 指定单库的流水读取。设备 ID 为空只允许按租户、时间和 mid 定位。
type LogRead struct {
	TenantID, DeviceID uuid.UUID
	Database           route.Database
	Page
	Filter
}
