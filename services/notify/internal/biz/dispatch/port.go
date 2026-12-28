// Package dispatch 定义 notify 内外两侧的单次许可、结果证据及可恢复派发语义。
package dispatch

import (
	"context"
	"maps"
	"time"
)

// Channel 标识固定外发协议。站内信不进入派发队列。
type Channel string

// 支持的外部渠道，值与协议去掉枚举前缀后的名称一致。
const (
	SMTP       Channel = "SMTP"
	AliSMS     Channel = "ALI_SMS"
	TencentSMS Channel = "TENCENT_SMS"
	AliVoice   Channel = "ALI_VOICE"
	DingTalk   Channel = "DINGTALK"
	Feishu     Channel = "FEISHU"
	WeCom      Channel = "WECOM"
	Webhook    Channel = "WEBHOOK"
)

// Operation 是一份许可对应的唯一操作。QUERY 只能由原物理发送派生。
type Operation string

// 三种操作严格隔离并发、参数和凭据范围。
const (
	Send  Operation = "SEND"
	Probe Operation = "PROBE"
	Query Operation = "QUERY"
)

// Endpoint 是只在控制面存储的已审批渠道候选或发布快照，必须用租户密钥信封加密。
// 各字段由渠道类别决定，无关字段禁止下发。ReceiptKey 不离开 API。
type Endpoint struct {
	Host, Sender, Username, Password                          string
	AccountID, AccessKeyID, AccessKeySecret, SignName, Caller string
	SDKAppID, SecretID, SecretKey, Region                     string
	Token                                                     string
	SigningKey                                                []byte
	URL, QueryURL                                             string
	ReceiptKey                                                []byte
}

// Ref 提供外发授权、锁内复验和结果定位所需的固定业务键。
// Purpose 取 BUSINESS、PROBE、SEND_TEST 或 VERIFY。ObjectID 是调用者持有的测试、挑战或投递记录 ID。
// 业务合并后 DispatchID 对应的目标清单由调用者冻结，封口后不得改变。
type Ref struct {
	TenantID, DispatchID, ObjectID, ChannelID string
	ChannelRevision, PolicyRevision           int64
	Channel                                   Channel
	Purpose                                   string
	Operation                                 Operation
	MemberCount                               int
	ExpiresAt                                 time.Time
}

// Content 是一次固定投递的必要信息。Destination 只对邮件、短信和语音填写。
// 厂商模板参数保持审核顺序，短信按预先评估的最坏分段数 SMSUnits 预扣。
type Content struct {
	Destination, Title, Text string
	TemplateID               string
	Parameters               []Parameter
	SMSUnits                 int
	Category, Event          string
	Severity, Count          int
	OccurredAt               time.Time
}

// Parameter 是一项具名且有序的审核模板参数。
type Parameter struct {
	Name, Value string
}

// Job 是已完成业务审批及收件人解析的待发意图。初始 Operation 为 Send 或 Probe。
// 提交时 Endpoint 仅用于计算受控指纹，每次许可由 Hooks.Authorize 重新提供活动凭据。
type Job struct {
	Ref
	Endpoint Endpoint
	Content  Content
	DueAt    time.Time
}

// Permit 是本轮授权。查询仅复核同一提供商主体的只读资格。
// Allowed=false 表示明确拒绝，DeferUntil 非零则表示延后；依赖故障由 error 表达。
type Permit struct {
	Allowed                bool
	ValidUntil, DeferUntil time.Time
	CredentialRevision     int64
	RateLimit              int
	Guard                  []byte
	QueryGrant             []byte            `json:"-"` // 可查证渠道的 SEND 与 QUERY 均须绑定同一 32 字节只读授权摘要。
	CheckGrants            func() bool       `json:"-"`
	Rejections             map[string]string `json:"-"` // 仅在冻结成员失效时向同一事务内的结算传递各目标的原因。
	Endpoint               Endpoint
}

// Update 是一次投递状态变化，State 只取 PROCESSING、ACCEPTED、DELIVERED、UNKNOWN、FAILED、SUPPRESSED、CONNECTED。
// ReceiptPending 与 ReconcileUntil 独立于原起发截止，Retryable 仅对有明确未受理依据的最终失败为真。
// Disputed 保留原结论及时间，只标注终局证据冲突。Rejections 只经本次回调传递，不写物理派发账本。
type Update struct {
	Ref
	State, Reason, EvidenceKind string
	AcceptedAt, DeliveredAt     time.Time
	ReceiptPending, Retryable   bool
	ReconcileUntil              time.Time
	Disputed                    bool
	Rejections                  map[string]string `json:"-" gorm:"-"`
}

// Equal 核对全部逻辑结算字段，重复观测不驱动新的业务修订。
func (u Update) Equal(v Update) bool {
	return u.Ref == v.Ref && u.State == v.State && u.Reason == v.Reason && u.EvidenceKind == v.EvidenceKind &&
		u.AcceptedAt.Equal(v.AcceptedAt) && u.DeliveredAt.Equal(v.DeliveredAt) &&
		u.ReceiptPending == v.ReceiptPending && u.Retryable == v.Retryable &&
		u.ReconcileUntil.Equal(v.ReconcileUntil) && u.Disputed == v.Disputed && maps.Equal(u.Rejections, v.Rejections)
}

// Hooks 是 notify-api 注入的授权及原子结算端口。Authorize 在事务外执行，
// CheckCurrent 与 Settle 在同一租户的短事务内调用，禁止在后两者等待远端。
type Hooks interface {
	Authorize(ctx context.Context, ref Ref) (Permit, error)
	CheckCurrent(ctx context.Context, ref Ref, permit Permit) error
	CheckCredential(ctx context.Context, ref Ref, revision int64) error
	Settle(ctx context.Context, u Update) error
}

// Queue 是控制面使用的持久派发端口。Enqueue 和 Retry 可共享调用者的租户事务。
// Lookup 返回当前结论，待启动任务的 State 为空。
type Queue interface {
	Enqueue(ctx context.Context, job Job) error
	Retry(ctx context.Context, tenantID, dispatchID, requestID string) error
	Lookup(ctx context.Context, tenantID, dispatchID string) (Update, error)
	Attempts(ctx context.Context, tenantID, dispatchID string) ([]Attempt, error)
}

// Attempt 是只读的去敏尝试流水，不含凭据或厂商标识。
type Attempt struct {
	ID                     string
	Number                 int
	Operation              Operation
	Result, EvidenceKind   string
	CreateTime, UpdateTime time.Time
}
