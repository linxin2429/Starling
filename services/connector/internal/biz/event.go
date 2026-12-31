package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// Kind 表示接入节点在 P2 能够产生的信封种类。
type Kind string

// 连接、断开、发布和设备确认共用一个有序分区。
const (
	PublishEvent    Kind = "publish"
	ConnectEvent    Kind = "connect"
	DisconnectEvent Kind = "disconnect"
	DeliveredEvent  Kind = "delivered"
)

// Envelope 创建后保持不变，全部重试沿用同一 MID 与接收时间。
type Envelope struct {
	ID         uuid.UUID
	Kind       Kind
	Session    Session
	Message    Message
	DownlinkID uuid.UUID
	Reason     Reason
}

// NewEnvelope 固定一次提交的事件标识。
func NewEnvelope(s Session, kind Kind, received time.Time) *Envelope {
	return &Envelope{ID: idgen.New(), Kind: kind, Session: s, Message: Message{Received: received}}
}

// TraceKind 表示连接追踪的种类。
type TraceKind string

// 只有实际写出 CONNACK 后才会出现 Connected。
const (
	Connected         TraceKind = "connected"
	ConnectRejected   TraceKind = "connect_rejected"
	Disconnected      TraceKind = "disconnected"
	PublishRejected   TraceKind = "publish_rejected"
	SubscribeRejected TraceKind = "subscribe_rejected"
)

// Trace 是无原始负载与密钥的连接追踪记录。
type Trace struct {
	ID             uuid.UUID
	Kind           TraceKind
	Session        Session
	Occurred       time.Time
	Reason, Detail string
	Code           byte
	Count          int32
}

// 异步发布器的可区分失败。本地名额不足与校验拒绝不表明分区停顿。
var (
	ErrPending         = errors.New("connector: 异步发布在途已满")
	ErrInvalidEnvelope = errors.New("connector: 信封未通过校验")
)

// Publisher 的每个方法仅发起一次异步提交，结果通道总是有且仅有一个值。
type Publisher interface {
	Partition(id uuid.UUID) int
	Publish(ctx context.Context, event *Envelope) <-chan error
	Trace(ctx context.Context, event *Trace) <-chan error
}

// FrameEntry 是一条已编码并通过校验的常规遥测。Traceparent 只在接入时被采样后填写。
type FrameEntry struct {
	Envelope    []byte
	Traceparent string
}

// Frame 是已封好的一帧。每次 Send 发送相同的编号与字节，结果通道总是有且仅有一个值。
type Frame interface {
	Send(ctx context.Context) <-chan error
}

// FramePublisher 把同一分区的多条常规遥测合成一帧，写入遥测原始日志。
type FramePublisher interface {
	Encode(ctx context.Context, event *Envelope) (FrameEntry, error)
	Seal(ctx context.Context, partition int, entries []FrameEntry) (Frame, error)
}
