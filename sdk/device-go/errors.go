package device

import "github.com/linxin2429/Starling/sdk/device-go/internal/events"

// RejectedError 表示平台在 MQTT 层永久拒绝的原因，3.1.1 隔离判定时 Code 为 0。
type RejectedError = events.RejectedError

// ReplyError 表示平台应答的非成功结果。错误文本只含码，应用可按需读取 Msg 和 Data。
type ReplyError = events.ReplyError

var (
	// ErrNotConnected 表示QoS0 上报时设备不在线。
	ErrNotConnected = events.ErrNotConnected
	// ErrSendRateLimited 表示QoS0 上报时无法取得发送令牌。
	ErrSendRateLimited = events.ErrSendRateLimited
	// ErrPayloadTooLarge 表示报文、属性或数据点数量超限。
	ErrPayloadTooLarge = events.ErrPayloadTooLarge
	// ErrOutboxFull 表示待发队列已满。
	ErrOutboxFull = events.ErrOutboxFull
	// ErrReplyTimeout 表示平台已确认但未收到应用应答。
	ErrReplyTimeout = events.ErrReplyTimeout
	// ErrOutcomeUnknown 表示报文写出后尚未确认，结果未知。
	ErrOutcomeUnknown = events.ErrOutcomeUnknown
	// ErrSessionTakenOver 表示同一设备在其他连接上线。
	ErrSessionTakenOver = events.ErrSessionTakenOver
	// ErrTopicNotAllowed 表示Topic 不合法、身份或方向错误。
	ErrTopicNotAllowed = events.ErrTopicNotAllowed
	// ErrRunning 表示客户端已在运行。
	ErrRunning = events.ErrRunning
)
