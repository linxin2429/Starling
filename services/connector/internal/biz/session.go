package biz

import (
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/identity"
)

// Key 是设备在协议上的身份。设备同名重建会复用此键，比较会话时还要核对租户和设备 ID。
type Key struct {
	ProductKey, DeviceName string
}

// ParseKey 解析并校验 MQTT 客户端标识。
func ParseKey(clientID string) (Key, error) {
	pk, dn, err := identity.ParseClientID(clientID)
	return Key{ProductKey: pk, DeviceName: dn}, err
}

// ClientID 返回设备在协议上的标识。
func (k Key) ClientID() string { return identity.ClientID(k.ProductKey, k.DeviceName) }

// Device 是从权威服务取得的非敏感设备身份，不能包含设备密钥。
type Device struct {
	Key
	TenantID, ProductID, DeviceID uuid.UUID
	Revision, CredentialRevision  int64
	Gateway                       bool
}

// Session 是注册表与本地会话的不可变快照。协议相关属性只在本地保存。
type Session struct {
	Device
	Node        string
	Epoch       int64
	ConnectTime time.Time
	MQTTVersion string
	RemoteAddr  string
	KeepAlive   uint16
	Fingerprint string
	Debug       bool
}

// ConnectionID 同时是 MQTT 引擎中的会话 ID，防止引擎按本地处理顺序接管。
func (s Session) ConnectionID() string {
	if s.Epoch == 0 {
		return ""
	}
	return s.ClientID() + "#" + strconv.FormatInt(s.Epoch, 10)
}

// Generation 表示一个槽位最近一次观测到的吊销水位代标记及本地观测时间。
type Generation struct {
	Token string
	Since time.Time
}

// Status 是会话注册表执行带条件更新的结果。
type Status string

// 会话登记与对账状态。
const (
	Registered Status = "ok"
	Stale      Status = "stale"
	Revoked    Status = "revoked"
	Superseded Status = "superseded"
	Restored   Status = "restored"
)

// Claim 保存登记结果、旧的所属节点及代次，或不允许登记时的吊销水位。
type Claim struct {
	Status                       Status
	Epoch, PriorEpoch, Watermark int64
	PriorNode                    string
}

// Lookup 是批量读取的逐项结果。单条损坏时保留索引，不能按缺失处理。
type Lookup struct {
	Session Session
	Found   bool
	Err     error
}

// Lease 是节点索引与独立租约的同轮观测，Err 非空时不得回收。
type Lease struct {
	Node          string
	Expires       time.Time
	Alive, Reaped bool
	Err           error
}

// Tenant 是租户启停状态与聚合版本。
type Tenant struct {
	ID      uuid.UUID
	Enabled bool
	Version int64
}

// Merge 是合并事件或全量同步后实际使用的租户状态。
type Merge struct {
	Tenant
	Result string
}

// 版本跳变过大时保留当前值，交由全量对账处理。
const (
	Applied      = "applied"
	Older        = "stale"
	RejectedJump = "rejected_jump"
)
