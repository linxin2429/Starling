package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// Key 标识同租户的对象。
type Key struct {
	TenantID, ID uuid.UUID
}

// Device 是取得可见性授权后的设备。产品键由产品配置提供。
type Device struct {
	ProductID uuid.UUID
	Name      string
}

// Devices 按调用者的数据权限核对设备身份。
type Devices interface {
	Resolve(context.Context, *principal.Principal, Key) (Device, error)
}

// Product 是由产品所有者发布的只读配置。
type Product struct {
	Key
	ProductKey                            string
	Raw, Numeric, BoolAsInt, RejectNewest bool
	ModelVersion, ScriptVersion           int64
	Subscriptions                         []string
}

// Products 提供配置、每个版本编译一次的模型及受限的缓存复核。
type Products interface {
	Product(context.Context, Key) (Product, error)
	// Current 直接查询权威配置，供低频人工干预核对当前发布版本。
	Current(context.Context, Key) (Product, error)
	ByKey(context.Context, uuid.UUID, string) (Product, error)
	Validator(context.Context, Product) (*tsl.Validator, error)
	Recheck(context.Context, Product) (Product, bool, error)
}

// Session 保存下行所需的会话快照。Node 为空表示离线。
type Session struct {
	Node, ConnectionID string
	Epoch              int64
	Connected          time.Time
}

// Sessions 只返回租户、产品、设备全部匹配的会话。
type Sessions interface {
	Lookup(context.Context, Command) (Session, error)
	Nodes(context.Context) ([]string, error)
}

// Outbound 负责一次向接入节点的下行请求，以及向已选定节点的一轮广播。
type Outbound interface {
	Send(context.Context, Session, Command, time.Time) Outcome
	Broadcast(context.Context, []string, Broadcast, []byte) (int64, int64)
	Subscribe(context.Context, uuid.UUID) (<-chan struct{}, func(), error)
}

// Encoder 将已经通过物模型校验的 JSON 编码成透传帧。
type Encoder interface {
	Encode(context.Context, Product, Command) ([]byte, Outcome)
	Reset(Product)
}

// Requests 读取命令或广播的幂等映射。不存在时返回零值。
type Requests interface {
	Request(context.Context, uuid.UUID, Request) (SavedRequest, error)
}

// Store 在每次写入的同一事务中处理意图、审计与事件。
type Store interface {
	Requests
	Create(context.Context, Command, Request) error
	RuleCommand(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) (Command, error)
	PurgeRuleAction(context.Context, Ref, time.Time) error
	Get(context.Context, Ref) (Command, error)
	History(context.Context, Ref) (Command, error)
	Change(context.Context, Ref, func(*Change) error) (Command, error)
	List(context.Context, Query) ([]Command, error)
	FindNumeric(context.Context, Key, int64, time.Time) (uuid.UUID, error)
	Superseded(context.Context, Command) (bool, error)
	Queued(context.Context, Key, uuid.UUID, int) ([]Command, error)
	StageResend(context.Context, Ref, int64, time.Time) (bool, error)
	TakeResend(context.Context, Ref, time.Time, time.Time) (ResendCursor, error)
	AdvanceResend(context.Context, ResendCursor, uuid.UUID, time.Time, time.Time) error
	PendingResend(context.Context, Ref) (bool, error)
	EvictFirst(context.Context, Key, time.Time) (uuid.UUID, error)
	StaleMembers(context.Context, Key, []uuid.UUID) ([]uuid.UUID, error)
	SaveIntent(context.Context, Intent) error
	Circuit(context.Context, Key) (Circuit, error)
	Override(context.Context, Circuit) (Circuit, error)
	CreateBroadcast(context.Context, Broadcast, Request) error
	FinishBroadcast(context.Context, Broadcast) (Broadcast, error)
	GetBroadcast(context.Context, Key) (Broadcast, error)
	ListBroadcasts(context.Context, Query) ([]Broadcast, error)
}

// Queue 是可由 PG 重建的队列索引，容量为零时忽略上限以补齐已有记录。
type Queue interface {
	NumericID(context.Context, Key) (int64, error)
	Add(context.Context, Command, int) (bool, error)
	Members(context.Context, Key) ([]uuid.UUID, error)
	Remove(context.Context, Key, []uuid.UUID) error
	NeedsResend(context.Context, Key) (bool, error)
	LimitBroadcast(context.Context, Key) error
}

// Scheduler 批量登记或取消同一操作的定时器。顺序与输入一致。
type Scheduler interface {
	Apply(context.Context, []Intent) ([]TimerResult, error)
}

// Observer 只接受枚举标签。
type Observer interface {
	Degraded(context.Context, string, error)
	Begin(context.Context, string, Command) (context.Context, func(Result, time.Duration))
	Waiting(delta int)
	Unmatched()
	TimeoutWriteFailed()
	ResendDegraded()
	Broadcast(result string)
	RuleDispatch(trigger, result string)
}

// Dependencies 集中列出业务依赖，禁止业务层自行建立外部连接。
type Dependencies struct {
	// RuleExternal 仅限制规则动作，空值关闭实际设备控制。目标审批和单次许可仍分别核对。
	RuleExternal func(uuid.UUID) bool
	Rules        RuleAuthority
	Targets      *rulecommand.Catalog
	Store        Store
	Queue        Queue
	Devices      Devices
	Products     Products
	Sessions     Sessions
	Encoder      Encoder
	Outbound     Outbound
	Scheduler    Scheduler
	Metrics      Observer
	Clock        clock.Clock
	IDs          idgen.Generator
}

// Options 保存已验证的业务参数。
type Options struct {
	DispatchTTL, RuleRetention                   time.Duration
	DefaultTimeout, DefaultTTL, Retention        time.Duration
	MaxSync, MaxSyncPerTenant, MaxListsPerTenant int
	QueueCapacity, ResendBatch                   int
	ResendDelay, ResendInterval                  time.Duration
	MaxAttempts                                  int64
}
