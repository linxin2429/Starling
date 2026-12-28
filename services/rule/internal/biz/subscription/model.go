// Package subscription 保存托管订阅的保留边界、授权条件、消费进度和临时领取规则。
// 业务位置只在订阅内有意义。消息在内部流中的实际序号、消费组内的确认进度不能相互代替。
package subscription

import (
	"crypto/sha256"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

var (
	// ErrInvalid 表示请求的范围或参数不合法。
	ErrInvalid = errorx.InvalidArgument("RULE_SUBSCRIPTION_RANGE_INVALID", "订阅范围或参数不合法")
	// ErrQuota 表示订阅或消费组已达到容量上限。
	ErrQuota = errorx.ResourceExhausted("RULE_SUBSCRIPTION_QUOTA", "超过订阅或消费组限额")
	// ErrPaused 表示消费组不能签票、领取或续租。
	ErrPaused = errorx.FailedPrecondition("RULE_GROUP_PAUSED", "消费组已暂停")
	// ErrUnavailable 表示暂时无法核实依赖，不能据此判定缺口或撤权。
	ErrUnavailable = errorx.Unavailable("RULE_DISPATCH_UNAVAILABLE", "订阅依赖暂不可用")
	// ErrReferenced 表示仍有引用、活跃成员或未处置的进度。
	ErrReferenced = errorx.FailedPrecondition("RULE_REFERENCE_IN_USE", "订阅仍被引用或有未处置的位置")
	// ErrDisabled 表示订阅未启用。
	ErrDisabled = errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "订阅未启用")
	// ErrNotFound 同时覆盖对象不存在与无权访问。
	ErrNotFound = errorx.NotFound(errorx.ReasonNotFound, "订阅或消费组不存在")
	// ErrConflict 表示配置、游标或预览已变更。
	ErrConflict = errorx.Aborted(errorx.ReasonConflict, "订阅或消费组已变更，请重新核对")
	// ErrDenied 表示当前主体或原授权不满足要求。
	ErrDenied = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "当前身份没有订阅操作权限")
	// ErrTicket 表示票据错误、过期或已用；不披露具体原因。
	ErrTicket = errorx.Unauthenticated(errorx.ReasonUnauthenticated, "订阅票据无效")
	// ErrUnknown 表示无法确定本次提交或回传的结果，须核对组进度。
	ErrUnknown = errorx.Internal(errorx.ReasonInternal, "请核对请求结果及消费进度").WithMetadata("outcome_unknown", "true")
)

const (
	// MaxWindow 限制每个组的未连续确认窗口。
	MaxWindow = 128
	// MaxBatch 限制领取和回执操作每次的项数。
	MaxBatch = 64
	// MaxPayload 限制单个投影的明文字节数。
	MaxPayload = 32 << 10
	// MaxBatchBytes 是一批明文总量上限。
	MaxBatchBytes = 512 << 10
	// MaxGroups 是单个订阅允许的活动组数。
	MaxGroups = 8
	// MaxAge 是物理保留的时间上界。
	MaxAge = 72 * time.Hour
	// MaxPositions 是单个订阅的最大可配置位置数。
	MaxPositions = 1_000_000
	// MaxLease 限制一次连续领取的累计时长。
	MaxLease = 300 * time.Second
	// MaxFailures 定义毒消息的连续失败阈值。
	MaxFailures = 10
	// StubTTL 是已越过连续进度的确认存根保留时长。
	StubTTL = 5 * time.Minute
	// TicketTTL 是单次握手票据授权上限。
	TicketTTL = 30 * time.Second
	// SessionTTL 是 WS 认证后的连接时长上限。
	SessionTTL = 5 * time.Minute
)

// Hash 是固定长度的机密令牌或不可变字节的摘要。
type Hash = [sha256.Size]byte

// Key 标识租户内的订阅及其可选消费组。
type Key struct {
	Tenant, Subscription, Group string
}

// Epochs 是租户、主体及其授权的不可替换代次。
type Epochs struct {
	Tenant, Principal, Grant int64
}

// Valid 表示三个来源都有明确的代次。
func (e Epochs) Valid() bool { return e.Tenant > 0 && e.Principal > 0 && e.Grant > 0 }

// Actor 来自已验证的内部主体或已兑换票据，应用身份额外绑定密钥记录与应用修订。
type Actor struct {
	Tenant, ID, KeyRef string
	AppRevision        int64
	Restricted         bool
	App                bool
	Epochs             Epochs
}

// Source 是发布人和消费应用都必须具备读权限的事件来源。
type Source struct {
	Kind, Product, TopicClass string
}

// Field 是已批准的标量字段，精度只允许校验，不得通过舍入补正。
type Field struct {
	SourcePath, OutputName, Type, Unit string
	Precision                          *int32
	SkipMissing                        bool
}

// Retention 是配置的双重保留边界。
type Retention struct {
	Duration time.Duration
	Count    int32
}

// Subscription 定义授权发布的上界，来源和字段集合创建后固定。
type Subscription struct {
	ID, DisplayName  string
	Creator          string
	Sources          []Source
	Fields           []Field
	Schema, Revision int64
	Retention        Retention
	Enabled          bool
	Owner            Actor
	Created, Updated time.Time
}

// Head 保存订阅位置上界和不可后退的下界。
type Head struct {
	Tail, Floor, Earliest int64
	Truncated             bool
	LastIndex             time.Time
}

// Group 是消费组配置及一份有界的进度快照。
type Group struct {
	ID, DisplayName, Start                           string
	Creator                                          string
	Apps                                             []string
	Lease                                            time.Duration
	Window                                           int32
	Revision, ACL                                    int64
	Paused                                           bool
	Poison                                           int64
	Generation, Anchor, Committed, Issued, ReadFloor int64
	Created, Updated                                 time.Time
}

// Lease 的摘要只允许本次持有者及原代次使用。确认存根与未确认窗口分开回收。
type Lease struct {
	Position, Attempt, ACL                  int64
	Recipient                               Actor
	Count, Failures                         int32
	Token                                   Hash
	First, Until, Visible, Acked, StubUntil time.Time
}

// GapCause 是消息不可交付的已核实原因。
type GapCause string

const (
	// GapAge 为逻辑保留到期。
	GapAge GapCause = "AGE"
	// GapCount 为条数上限导致的淘汰。
	GapCount GapCause = "COUNT"
	// GapEvicted 为存储主节点确认消息已缺失。
	GapEvicted GapCause = "STREAM_EVICTED"
	// GapIndex 为动作截止仍无法取得索引证据。
	GapIndex GapCause = "INDEX_GAP"
	// GapRestore 为恢复后确认原记录缺失。
	GapRestore GapCause = "RESTORE_GAP"
	// GapRevoked 为原来源或长期授权已经失效。
	GapRevoked GapCause = "SOURCE_REVOKED"
)

// Span 是包含两个端点的一段业务位置。
type Span struct{ From, Through int64 }

// Gap 是某个组在特定消费代次内尚未确认的连续缺口。
type Gap struct {
	ID                                    string
	Span                                  Span
	Cause                                 GapCause
	Generation, Earliest, Committed, Tail int64
	Created, Resolved                     time.Time
}

// Entry 绑定唯一的原始记录，不保存客户可用的凭据或载荷。
type Entry struct {
	Owner                         Actor
	SourceAuth                    string
	Revision                      int64
	Position, Sequence, CreatedNS int64
	StreamEpoch, Action, Dispatch string
	Wire                          Hash
	Created, Published, Expires   time.Time
	Ready                         bool
	Missing                       GapCause
}

// Snapshot 的 Entries 只覆盖本次请求会触及的有界位置，不能通过窗口推断全部积压。
type Snapshot struct {
	Sub        Subscription
	Head       Head
	Group      Group
	Leases     map[int64]Lease
	Entries    map[int64]Entry
	Gaps       []Gap
	Count      int
	References int64
	Impact     RetentionPreview
	Stats      Stats
	AsOf       time.Time
	Ticket     Ticket
}

// Stats 是同一快照下的进度、在途、缺口和未确认数量。
type Stats struct {
	Inflight, Retryable            int32
	Outstanding, Missing, Indexing int64
	Oldest                         time.Time
}

// Ticket 对应一次已签发但尚未兑换的握手，持久层只保存摘要。
type Ticket struct {
	Key                       Key
	Actor                     Actor
	ID                        string
	Token, Source             Hash
	Revision, ACL, Generation int64
	Expires                   time.Time
}

// Session 只存在于握手所在进程，任何一次操作仍要核实原授权。
type Session struct {
	Slot    string
	Window  int32
	ID      string
	Ticket  Ticket
	Expires time.Time
}

// RetentionImpact 是一个消费组可能新增的损失。
type RetentionImpact struct {
	Group string
	Count int64
}

// RetentionPreview 基于当前尚未确认的位置计算，摘要不应绑定易变化的查询时刻。
type RetentionPreview struct {
	Through int64
	Impacts []RetentionImpact
	Digest  Hash
	AsOf    time.Time
}

// SeekPreview 将跳过和可能再次交付的位置分别展示。
type SeekPreview struct {
	Generation, Committed, Tail int64
	Skipped                     []Span
	DuplicatePrefix             Span
	Redelivered                 []int64
	Digest                      Hash
}
