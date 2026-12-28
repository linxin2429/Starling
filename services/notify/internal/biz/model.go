// Package biz 定义通知配置、接管、投递、收件与核验用例。外部操作通过显式端口执行。
package biz

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// 领域错误不携带变量值、联系方式、密钥及第三方错误原文。
var (
	ErrNotFound      = errorx.NotFound("NOTIFY_RESOURCE_NOT_FOUND", "通知资源不存在")
	ErrMissingResult = errorx.NotFound("NOTIFY_RESULT_NOT_FOUND", "尚无可核实的通知结果")
	ErrSelector      = errorx.InvalidArgument("NOTIFY_SELECTOR_INVALID", "接收人选择不符合渠道或范围约束")
	ErrName          = errorx.AlreadyExists("NOTIFY_NAME_DUPLICATED", "通知资源名称已被使用")
	ErrApproval      = errorx.FailedPrecondition("NOTIFY_APPROVAL_REQUIRED", "未获得对应内容的有效审批")
	ErrDisabled      = errorx.FailedPrecondition("NOTIFY_VERSION_DISABLED", "指定修订或依赖已失效")
	ErrReceipt       = errorx.FailedPrecondition("NOTIFY_RECEIPT_UNSUPPORTED", "该渠道不支持指定回证")
	ErrRetry         = errorx.FailedPrecondition("NOTIFY_RETRY_FORBIDDEN", "没有可安全补偿的投递")
	ErrUnverified    = errorx.FailedPrecondition("NOTIFY_TARGET_UNVERIFIED", "地址持有证明或使用许可无效")
	ErrDenied        = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "不允许当前主体操作")
	ErrConflict      = errorx.Aborted(errorx.ReasonConflict, "通知记录已改变，请重新读取")
	ErrRate          = errorx.ResourceExhausted(errorx.ReasonRateLimited, "已达通知配额上限")
	ErrUnavailable   = errorx.Unavailable(errorx.ReasonUnavailable, "通知依赖暂不可用")
	ErrIntegrity     = errorx.Internal(errorx.ReasonInternal, "通知持久记录不一致")
)

// Kind 是共享修订状态机管理的资源类别。
type Kind string

// 各类资源的稳定存储值。
const (
	Channel      Kind = "channel"
	Contact      Kind = "contact"
	Template     Kind = "template"
	Route        Kind = "route"
	Announcement Kind = "announcement"
)

// Phase 是配置修订的生命周期。只有已发布修订可作为业务依赖。
type Phase string

// 各类资源的状态。
const (
	Draft     Phase = "draft"
	Review    Phase = "review"
	Verifying Phase = "verifying"
	Published Phase = "published"
	Disabled  Phase = "disabled"
	Retired   Phase = "retired"
)

// 固定分类与业务来源。来源只能由已签名的原始意图确认。
const (
	CategoryAlarm                     = "ALARM"
	CategorySecurity                  = "SECURITY"
	CategoryRule                      = "RULE"
	SourceAlarm                       = "ALARM"
	SourceRule                        = "RULE"
	SourceTest                        = "SEND_TEST"
	Inbox            dispatch.Channel = "INBOX"
)

// Reference 指向本租户内的不可变资源修订。
type Reference struct {
	ID      uuid.UUID
	Version int64
}

// Resource 是可编辑头与当前或指定修订的组合。Sequence 用于 etag，Version 供已发布依赖固定引用。
type Resource struct {
	Reference
	Kind                        Kind
	RevisionID                  uuid.UUID
	Sequence                    int64
	State                       Phase
	CreatedAt, UpdatedAt        time.Time
	Editor, Submitter, Approver uuid.UUID
	ApprovedAt                  time.Time
	Digest                      []byte
	Grants                      []Grant
	Definition                  Definition
	Approval                    Approval
}

// Approval 保存发布时核实的能力、静态受众和验证渠道。
type Approval struct {
	EndpointHint, AddressHint string
	DeliveryCapable, External bool
	Variables                 []Variable
	Targets                   []uuid.UUID
	Verification              Reference
	CredentialRevision        int64
	AccountHash               []byte
	Query                     *Grant
	Rotate                    bool
	ReadCount                 int32
}

// Definition 是审批内容。端点、地址、模板、收件人和公告持久化时信封加密。
type Definition struct {
	DisplayName                        string
	ChannelType                        dispatch.Channel
	Endpoint                           dispatch.Endpoint
	RateLimit                          int32
	RequireReceipt, Verification       bool
	VerificationTemplate, TestTemplate string
	Address, Locale                    string
	Availability                       Schedule
	Consent                            Consent
	Category, DefaultLocale            string
	Variables                          []Variable
	Localizations                      []Localization
	Sources                            []string
	Bindings                           []Binding
	MergeWindow                        time.Duration
	MaxAge                             time.Duration
	Texts                              []AnnouncementText
	AllUsers                           bool
	Audience                           []Selector
	StartAt, EndAt                     time.Time
}

// Consent 约束联系人同意接收的用途、渠道和期限。
type Consent struct {
	Categories []string
	Channels   []dispatch.Channel
	ExpiresAt  time.Time
}

// Binding 固定一条分支的渠道、模板、接收人选择。
type Binding struct {
	Channel, Template Reference
	Selectors         []Selector
}

// Selector 按种类选择目标。Version 仅用于外部联系人。
type Selector struct {
	Kind        string
	ID          uuid.UUID
	Version     int64
	Descendants bool
}

// 允许的收件人选择器。
const (
	User       = "user"
	Role       = "role"
	Department = "department"
	OnCall     = "on_call"
	External   = "contact"
	Endpoint   = "endpoint"
)

// AnnouncementText 为不含变量的共享公告。
type AnnouncementText struct {
	Locale, Title, Body string
}

// AnnouncementView 只包含对本人可见的公告内容。
type AnnouncementView struct {
	Reference
	AnnouncementText
	StartAt, EndAt, CreatedAt, UpdatedAt, ReadAt time.Time
}

// Preference 由本人维护，缺省时仅站内信开启。证明独立持久化，不能通过修改偏好获得。
type Preference struct {
	UserID                                 uuid.UUID
	Revision                               int64
	CreatedAt, UpdatedAt                   time.Time
	Disabled, EmailVerified, PhoneVerified bool
	Locale                                 string
	Quiet                                  Schedule
	Subscriptions                          []Subscription
	Withdrawals                            map[string]int64
}

// Subscription 限定分类与渠道的显式选择，拒绝优先。
type Subscription struct {
	Category string
	Channel  dispatch.Channel
	Enabled  bool
}

// InboxMessage 是本人的站内信，删除后保留唯一键及时间，不保留明文。
type InboxMessage struct {
	ID, UserID, DispatchID                  uuid.UUID
	Title, Body, Category                   string
	CreatedAt, UpdatedAt, ReadAt, DeletedAt time.Time
	Revision                                int64
}
