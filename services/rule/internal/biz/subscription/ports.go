package subscription

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Query 规定本次事务需要的组窗口、回执存根或保留预览，任何查询都必须有租户。
type Query struct {
	Key       Key
	Method    string
	Positions []int64
	Target    int64
	Retention Retention
	Ticket    Hash
}

// Command 对应一次有审计的操作。Fingerprint 是不含传输细节的规范业务请求摘要。
type Command struct {
	Query
	Actor                     Actor
	Revision, ACL, Generation int64
	RequestID, Reason         string
	Fingerprint               Hash
}

// Secret 表示成功结果不能以任何形式持久化和重放。
func (c *Command) Secret() bool {
	return c.Method == "pull" || c.Method == "issue_ticket" || c.Method == "open"
}

// Reply 可缓存普通变更和回执结果。票据、明文投影和回执令牌只在单次调用中可见。
type Reply struct {
	Sub      Subscription
	View     GroupView
	Receipts ReceiptBatch
	Batch    Batch     `json:"-"`
	Ticket   string    `json:"-"`
	Expires  time.Time `json:"-"`
}

// GroupView 是管理面可以读取的配置和进度，不含任何回执凭据。
type GroupView struct {
	Group Group
	Head  Head
	Gap   *Gap
}

// View 提取组的公开管理视图。
func (s *Snapshot) View() GroupView {
	return GroupView{Group: s.Group, Head: s.Head, Gap: s.CurrentGap()}
}

// ListQuery 是经服务边界解码和授权的分页条件。
type ListQuery struct {
	Key                  Key
	Kind, State, Creator string
	Offset               int64
	Limit                int32
	Start, End, Before   time.Time
	BeforeID             string
}

// Page 每次只包含一种目标的结果。
type Page struct {
	Subscriptions []Subscription
	Groups        []GroupView
	Gaps          []Gap
	Total         int32
}

// Revocation 标明原代次中已分别证实失权的消费租约或签票资格。
type Revocation struct{ Leases, Tickets bool }

// Store 在每次读取中提供同一快照，在写入中锁定头、组与游标后再调用变更函数。
// Commit 保存进度、凭据摘要、幂等结果和审计，事务回滚时不得向客户返回结果。
type Store interface {
	Get(ctx context.Context, q Query) (*Snapshot, error)
	List(ctx context.Context, q ListQuery) (Page, error)
	Commit(ctx context.Context, cmd Command, apply func(*Snapshot) (Reply, error)) (Reply, error)
	Missing(ctx context.Context, key Key, entry Entry, cause GapCause) error
	Release(ctx context.Context, key Key, who Actor, revoked Revocation) error
	Acquire(ctx context.Context, k Key, a Actor, kind string, until time.Time) (string, error)
	Return(ctx context.Context, k Key, slot string) error
}

// Locator 只用票据摘要定位租户。定位成功不能替代持久层中的条件兑换。
type Locator interface {
	Put(ctx context.Context, ticket Ticket) error
	Find(ctx context.Context, digest Hash) (tenant, id string, err error)
}

// LeaseCheck 将 IAM 校验与其后的广播失效、超时和撤销关联。签发和写出使用更严格的时限。
type LeaseCheck interface {
	Valid() bool
	CanDispatch() bool
}

// Permit 只在当前调用中持有，不得复用来授权下一批次。
type Permit struct {
	binding       Command
	claims        []deliveryClaim
	Origins       []LeaseCheck
	DispatchUntil time.Time
	Actor         Actor
	Expires       time.Time
	Check         LeaseCheck
}

// Current 表示本次领用或发出载荷的短时许可仍然有效。
func (p Permit) Current() bool { return p.Check != nil && p.Check.CanDispatch() }

// Authority 同时校验来源读权限和本次动作。已有代次时只接受完全匹配的仍有效授权。
type Authority interface {
	Check(ctx context.Context, actor Actor, permissions []string) (Permit, error)
}

// Evidence 是核对内部流、绑定授权和来源后的单项结论。只有确认缺失时才填写 Cause。
type Evidence struct {
	Origin   LeaseCheck
	Delivery Delivery
	Cause    GapCause
	Expires  time.Time
}

// Reader 从存储主节点按内部序号读取；只核对保留时不解密原文。
type Reader interface {
	Resolve(ctx context.Context, key Key, entry Entry, decrypt bool) (Evidence, error)
}

// Metrics 是低基数的订阅访问指标。
type Metrics interface {
	SubRequest(ctx context.Context, operation, result string)
	SubReceipt(ctx context.Context, result string)
}

// Service 协调读取、外部核实和本地原子提交。长等待与所有外部访问都在事务外。
type Service struct {
	db      Store
	auth    Authority
	locator Locator
	reader  Reader
	clk     clock.Clock
	metrics Metrics
	limits  limiter
	gate    Gate
}

// New 创建独立的订阅协调器。
func New(db Store, auth Authority, locator Locator, reader Reader, clk clock.Clock, metrics Metrics,
	gate Gate,
) *Service {
	return &Service{
		db: db, auth: auth, locator: locator, reader: reader, clk: clk, metrics: metrics, gate: gate,
		limits: limiter{tenants: map[string]int{}},
	}
}

// 时间按数据库微秒精度比较，半开区间的终点不可再领取。
func (s *Service) now() time.Time { return s.clk.Now().UTC().Truncate(time.Microsecond) }
