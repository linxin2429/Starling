package biz

import (
	"context"
	"crypto/x509"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/devicesign"
)

// Certificate 表示 TLS 提供的验证链及其要绑定的设备。Chain[0] 是叶子证书，复核时另带 Epoch。
type Certificate struct {
	Device      Device
	Fingerprint string
	Chain       []*x509.Certificate
	Epoch       int64
}

// Result 表示接入或上行处理结果，传输层负责映射到所协商的协议版本。
type Result string

// 接入结果是有界指标值。
const (
	Accepted              Result = "accepted"
	BadProtocol           Result = "bad_protocol"
	BadClientID           Result = "bad_client_id"
	AuthFailed            Result = "auth_failed"
	NotAuthorized         Result = "not_authorized"
	Unsupported           Result = "unsupported"
	Banned                Result = "banned"
	RateLimited           Result = "rate_limited"
	TenantSuspended       Result = "tenant_suspended"
	UplinkUnavailable     Result = "uplink_unavailable"
	DependencyUnavailable Result = "dependency_unavailable"
	RegistryUnavailable   Result = "registry_unavailable"
	TakenOver             Result = "superseded"
	Overloaded            Result = "overloaded"
	Draining              Result = "draining"
	Aborted               Result = "aborted"
)

// 上行结果中 Queued 表示确认尚未完成，不直接计入指标。
const (
	Queued      Result = "queued"
	Committed   Result = "committed"
	Denied      Result = "denied"
	Malformed   Result = "malformed"
	Unavailable Result = "unavailable"
	Invalid     Result = "invalid"
)

// Reason 表示下线或连接日志中的拒绝原因。
type Reason string

// 下线原因按设备协议 §11.7 枚举。节点回收独占 NodeDown。
const (
	Disconnect         Reason = "disconnect"
	KeepaliveTimeout   Reason = "keepalive_timeout"
	ConnectionLost     Reason = "connection_lost"
	SessionTakenOver   Reason = "session_taken_over"
	Kicked             Reason = "kicked"
	AccessReset        Reason = "credential_reset"
	Disabled           Reason = "disabled"
	Deleted            Reason = "deleted"
	TopoRemoved        Reason = "topo_removed"
	Suspended          Reason = "tenant_suspended"
	CertificateRevoked Reason = "certificate_revoked"
	TooFrequent        Reason = "rate_limited"
	UplinkFailed       Reason = "uplink_unavailable"
	ProtocolError      Reason = "protocol_error"
	NodeDrain          Reason = "node_drain"
	NodeDown           Reason = "node_down"
)

// 连接日志记录以下拒绝原因，按窗口合并次数。
const (
	ACLDenied            Reason = "acl_denied"
	TopicTooLong         Reason = "topic_too_long"
	UserPropertyTooLarge Reason = "user_property_too_large"
	SharedSubscription   Reason = "shared_subscription"
	SubscriptionLimit    Reason = "subscription_limit"
)

// ClientIdentity 仅存在于认证期间。不得把口令写入会话或日志。
type ClientIdentity struct {
	Key
	Password    devicesign.Password
	Chain       []*x509.Certificate
	Fingerprint string
}

// SessionSpec 是适配层完成协议格式与能力检查后传入的建连请求。
type SessionSpec struct {
	Identity                ClientIdentity
	RemoteAddr, MQTTVersion string
	KeepAlive               uint16
	Will                    *Message
	WillRetainIgnored       bool
}

// Message 为适配层解析后的报文。Problem 用于内容已超过上限或范围检查失败的报文。
type Message struct {
	Topic      string
	QoS        byte
	Payload    []byte
	Properties map[string]string
	Received   time.Time
	Problem    Reason
}

// Ack 表示一次上行的最终处理结果。
type Ack struct {
	Result Result
	Reason Reason

	// Finish 仅在已接收的同步 QoS2 报文上设置。传输层必须在本次处理结束时调用一次，
	// 包括 PUBREC 写出、写失败或因断开而放弃确认。无需等待对端的 PUBREL。
	Finish func()
}

// Outbound 描述待投递的单份下行，MID 非零时跟踪 QoS1 送达回执。
type Outbound struct {
	MID         uuid.UUID
	Topic       string
	QoS         byte
	Payload     []byte
	Properties  map[string]string
	Correlation []byte
	Expires     time.Time
	shared      *broadcastPayload
}

// Receipt 表示投递结果，由传输层决定实际降级后的 QoS。
type Receipt struct {
	Result, Detail string
	Recipients     int32
}

// 投递结果与 DeliveryAck 的 result 一一对应。
const (
	Written       = "WRITTEN"
	Expired       = "EXPIRED"
	NoSession     = "NO_SESSION"
	NotSubscribed = "NOT_SUBSCRIBED"
	Limited       = "RATE_LIMITED"
	DeliveryError = "ERROR"
)

// Wire 是单个设备连接的传输端口。Deliver 在实际报文大小检查之后调用 admit。
type Wire interface {
	Closed() bool
	Disconnect(reason Reason)
	Deliver(message *Outbound, admit func(qos byte) Receipt) Receipt
}

// Link 是单个已登记会话的上行、订阅与生命周期端口。
// Publish 在返回 Queued 时负责按序调用完成回调；同步返回时不得调用。
type Link interface {
	Session() Session
	Ready() bool
	CanAcknowledge() bool
	Connected()
	Closed(reason Reason, publishWill bool, code byte)
	CanSubscribe(filter string) bool
	SubscriptionRejected(filter string, reason Reason)
	CanPublish(topic string) bool
	ReservePublish(ctx context.Context, size int, deadline time.Time) (release func(), err error)
	Publish(m *Message, done func(Ack)) Ack
	Delivered(mid uuid.UUID, topic string)
}

// Handshake 是连接处理结果。未登记设备时，拒绝结果中仅有已核实的身份可用于追踪。
type Handshake struct {
	Session Session
	Link    Link
	Result  Result
}

// Handler 是接入用例的调用入口。拒绝日志的原因码以适配层实际写出的值为准。
type Handler interface {
	Draining() bool
	Connect(ctx context.Context, spec *SessionSpec, wire Wire) Handshake
	Rejected(session Session, result Result, code byte)
}
