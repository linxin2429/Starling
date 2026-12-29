package query

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// Kind 区分设备流水与仅供链路核对的指令流水。
type Kind int

// 流水类别。
const (
	EventLog Kind = iota + 1
	StatusLog
	MessageLog
	ConnectionLog
	CommandLog
	DeviceLog
	JobLog
	OTALog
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
	GatewayID                                        uuid.UUID
	Topic, Method, MessageID, Reason, Node, Protocol string
	Code, PayloadSize, EventCount, QoS, DroppedCount int32
	Payload                                          []byte
	Latency                                          time.Duration
	Simulated, Duplicate                             bool
	Dropped                                          []string
}

// Connection 是连接生命周期流水及聚合后的接入拒绝记录。
type Connection struct {
	GatewayID                                                                 uuid.UUID
	Kind, Node, RemoteAddr, Protocol, MQTTVersion, Reason, Detail, AuthMethod string
	Epoch                                                                     int64
	ReasonCode, OccurrenceCount                                               int32
	Keepalive                                                                 time.Duration
}

// DeviceRecord 保留设备上报的正文和修正前后的时间依据。
type DeviceRecord struct {
	Level, Module, Code, TraceID, Content string
	ReceiveTime                           time.Time
	Corrected                             bool
}

// JobRecord 对应一次已结束的尝试。未报告进度与进度为零有不同含义。
type JobRecord struct {
	JobID, ExecutionID, CommandMID uuid.UUID
	Attempt                        int32
	Type, State, ErrorReason       string
	Progress                       *int32
	Created, Started               time.Time
}

// OTARecord 表示一次模块版本变化或升级结束。
type OTARecord struct {
	Revision                                              int64
	Kind, Module, PreviousVersion, Version, TargetVersion string
	JobID, ExecutionID                                    uuid.UUID
	Attempt                                               *int32
	State, ErrorReason                                    string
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
	Log        *DeviceRecord
	Job        *JobRecord
	OTA        *OTARecord
}

// Filter 约束流水，MID 集合和方法条件仅供链路关联使用。
type Filter struct {
	visible           []uuid.UUID // 仅由 Visibility 按打包报文中的事件键生成。
	Prefix            uuid.UUID   // 用于按事件 mid 查找时间前缀相同的报文。
	KeysOnly          bool        // 可见性判断之前只读取定位键和事件数量。
	Kind              Kind
	EventID, Level    string
	Module, Code      string
	JobID             uuid.UUID
	FailedOnly        bool
	MIDs              []uuid.UUID
	Method, MessageID string
}

// LogRead 指定单库的流水读取。设备 ID 为空只允许定位链路或读取已核实可见的事件。
type LogRead struct {
	TenantID, DeviceID uuid.UUID
	Database           route.Database
	Page
	Filter
}

// VisibleDevices 是跨子表读取事件正文时已核实的设备集合。
func (f Filter) VisibleDevices() []uuid.UUID { return f.visible }

// Scoped 限制未指定单台设备的查询，只放行定位键或已核实可见范围的事件正文。
func (r LogRead) Scoped() bool {
	if r.DeviceID != uuid.Nil {
		return true
	}
	if r.Kind.DeviceArchive() {
		return false
	}
	if r.KeysOnly {
		return len(r.MIDs) > 0 || r.Prefix != uuid.Nil
	}
	return r.Kind == EventLog && len(r.visible) > 0 && len(r.MIDs) > 0
}
