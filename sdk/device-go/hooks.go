package device

import "github.com/linxin2429/Starling/sdk/device-go/internal/events"

// Receipt 表示一次上行的结果，Committed 表示平台曾经确认持久化，Attempts 为写出次数。
type Receipt = events.Receipt

// Disconnect 表示一次连接尝试结束的原因与后续动作，By 为 local、server 或 network。
type Disconnect = events.Disconnect

// Alert 表示需要应用关注的长退避或持续超限。
type Alert = events.Alert

// UplinkAttempt 表示一次 PUBLISH 的确认信息。
type UplinkAttempt = events.UplinkAttempt

// UplinkResult 表示一条上行结束时的确认和应答信息。
type UplinkResult = events.UplinkResult

// UplinkFault 表示无法配对的空 ID 应答，附相同方法最近一次发送的线索。
type UplinkFault = events.UplinkFault

// Downlink 表示下行请求与重复判定。
type Downlink = events.Downlink

// DownlinkResult 表示下行的本次处理结果，Replied 表示应答已入队。
type DownlinkResult = events.DownlinkResult

// Ignored 表示未处理的下行或无法配对的应答。
type Ignored = events.Ignored

// Hooks 表示一组同步回调，可留空。回调不可阻塞或调用阻塞式的上报方法，需支持并发调用。
// UplinkSending 在每次上报写入传输层之前执行，包含 QoS0 与重发，不含下行应答。
// 此时可按本地回执 ID 关联先于 PUBACK 到达的业务应答，写出与确认结果见 UplinkAttempt。
type Hooks = events.Hooks
