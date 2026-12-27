// Package events 定义各子系统共享的设备回调和结果，不依赖传输库。
package events

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
)

// Receipt 表示一次上行的结果，Committed 表示平台曾经确认持久化，Attempts 为写出次数。
type Receipt struct {
	ID        string
	Committed bool
	Reply     *alink.Reply
	Attempts  int
}

// Disconnect 表示一次连接尝试结束的原因与后续动作，By 为 local、server 或 network。
type Disconnect struct {
	Online     bool
	AcceptedAt time.Time
	By         string
	Code       byte
	Err        error
	Class      string
	RetryIn    time.Duration
}

// Alert 表示需要应用关注的长退避或持续超限。
type Alert struct {
	Class string
	Code  byte
	Err   error
}

// UplinkAttempt 表示一次 PUBLISH 的确认信息。
type UplinkAttempt struct {
	// SentAt 为本次出队开始写入的时间，与 Duration 使用相同的单调时钟。
	SentAt time.Time
	// RetryCause 在首次写出时为空，其后说明为什么需要本次重发。
	RetryCause        string
	Method, ID, Topic string
	Attempt, Bytes    int
	Code              byte
	Duration          time.Duration
	Err               error
}

// UplinkResult 表示一条上行结束时的确认和应答信息。
type UplinkResult struct {
	Method, ID, Topic string
	Receipt           *Receipt
	ReplyLatency      time.Duration
	Err               error
}

// UplinkFault 表示无法配对的空 ID 应答，附相同方法最近一次发送的线索。
type UplinkFault struct {
	Method      string
	Code        int
	Msg, LastID string
	LastSent    time.Time
}

// Downlink 表示下行请求与重复判定。
type Downlink struct {
	Method, ID, Topic string
	Bytes             int
	Duplicate         bool
}

// DownlinkResult 表示下行的本次处理结果，Replied 表示应答已入队。
type DownlinkResult struct {
	Method, ID        string
	Code              int
	Executed, Replied bool
	Duration          time.Duration
}

// Ignored 表示未处理的下行或无法配对的应答。
type Ignored struct {
	Reason, Topic, Method, ID string
	Code                      int
}

// Hooks 表示一组同步回调，可留空。回调不可阻塞或调用阻塞式的上报方法，需支持并发调用。
type Hooks struct {
	Connected            func(endpoint string, keepAlive time.Duration, acceptedAt time.Time)
	Disconnected         func(Disconnect)
	Alert                func(Alert)
	SubscriptionRejected func(filter string, code byte)
	// UplinkSending 在每次上报写入传输层前同步调用，包含 QoS0 与重发，不含下行应答。
	// id 为本地回执 ID，可以为空。at 与 UplinkAttempt.SentAt 相同，不代表报文已发送成功。
	UplinkSending    func(id string, at time.Time)
	UplinkAttempt    func(UplinkAttempt)
	UplinkDone       func(UplinkResult)
	UplinkFault      func(UplinkFault)
	UplinkPaused     func(code byte, wait time.Duration)
	DownlinkReceived func(Downlink)
	DownlinkDone     func(DownlinkResult)
	DownlinkIgnored  func(Ignored)
	DedupEvicted     func(method, id string)
	DedupFailed      func(method, id string, err error)
}

// RejectedError 表示平台在 MQTT 层永久拒绝的原因，3.1.1 隔离判定时 Code 为 0。
type RejectedError struct {
	Code byte
}

// ReplyError 表示平台应答的非成功结果。错误文本只含码，应用可按需读取 Msg 和 Data。
type ReplyError struct {
	Code int
	Msg  string
	Data jsontext.Value
}

// Error 返回永久拒绝的 MQTT 原因码。
func (e *RejectedError) Error() string {
	return fmt.Sprintf("device: 平台拒绝发布（0x%02X）", e.Code)
}

// Error 仅返回应答码，不包含对端提供的文本与数据。
func (e *ReplyError) Error() string { return fmt.Sprintf("device: 平台应答 %d", e.Code) }

var (
	// ErrNotConnected 表示QoS0 上报时设备不在线。
	ErrNotConnected = errors.New("device: QoS0 上报时设备不在线")
	// ErrSendRateLimited 表示QoS0 上报时无法取得发送令牌。
	ErrSendRateLimited = errors.New("device: QoS0 上报时无法取得发送令牌")
	// ErrPayloadTooLarge 表示报文、属性或数据点数量超限。
	ErrPayloadTooLarge = errors.New("device: 报文、属性或数据点数量超限")
	// ErrOutboxFull 表示待发队列已满。
	ErrOutboxFull = errors.New("device: 待发队列已满")
	// ErrReplyTimeout 表示平台已确认但未收到应用应答。
	ErrReplyTimeout = errors.New("device: 平台已确认但未收到应用应答")
	// ErrOutcomeUnknown 表示报文写出后尚未确认，结果未知。
	ErrOutcomeUnknown = errors.New("device: 报文写出后尚未确认，结果未知")
	// ErrSessionTakenOver 表示同一设备在其他连接上线。
	ErrSessionTakenOver = errors.New("device: 同一设备在其他连接上线")
	// ErrTopicNotAllowed 表示Topic 不合法、身份或方向错误。
	ErrTopicNotAllowed = errors.New("device: Topic 不合法、身份或方向错误")
	// ErrRunning 表示客户端已在运行。
	ErrRunning = errors.New("device: 客户端已在运行")
)
