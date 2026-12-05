package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 本文件定义租户封禁哈希、租户状态列表与代租户审计的端口（设计第 15 节，T2）。
//go:generate mockgen -source=tenant_ports.go -destination=mock/mock_tenant.go -package=mock

// TenantRecord 是一个租户的状态与版本（事件或 ListTenantStates 的一项）。
type TenantRecord struct {
	TenantID uuid.UUID
	Entry    TenantEntry
}

// MergeResult 是一个租户条目的合并结果。
type MergeResult int

// 合并结果。
const (
	// MergeApplied 表示已写入（版本更大）。
	MergeApplied MergeResult = iota + 1
	// MergeStale 表示版本不大于已存版本，未写入。
	MergeStale
	// MergeRejectedJump 表示版本超过「已存版本 + 跳变上限」，未写入（只用于事件）。
	MergeRejectedJump
)

// TenantStateStore 是租户封禁哈希 iot:apigw:tenant:states 的写入端（单键 Lua，设计第 5.7、6.2 节）。
type TenantStateStore interface {
	// MergeEvent 按版本合并一条事件（maxJump > 0 时版本超过「已存版本 + maxJump」不写入，无条目时以 0 为基准），
	// 写入后在同一连接上 WAITAOF；计数不足返回错误。
	MergeEvent(ctx context.Context, rec TenantRecord, maxJump int64) (MergeResult, error)
	// BeginRebuild 以 HSETNX 写入随机的 _gen 并返回当前 _gen（并发重建共用同一个值）。
	BeginRebuild(ctx context.Context) (gen string, err error)
	// MergeRebuildPage 按版本合并全量列表的一页（不设跳变上限，不写 _gen）。
	MergeRebuildPage(ctx context.Context, recs []TenantRecord) error
	// FinishRebuild 在 _gen 仍等于 gen 时写入 _synced（Valkey TIME）；_gen 已变（表中途丢失）时 completed 为 false。
	FinishRebuild(ctx context.Context, gen string) (completed bool, err error)
	// Invalidate 删除 _synced 与 _gen 并等待 WAITAOF（apigw-dom-tenant 将新建或有序号缺口）。
	Invalidate(ctx context.Context) error
}

// TenantPage 是 ListTenantStates 的一页。
type TenantPage struct {
	Records       []TenantRecord
	NextPageToken string
}

// TenantStateSource 是 iam 的租户状态列表（InternalService.ListTenantStates，按租户 ID 升序的键集分页）。
// 游标非法或失效时返回包装了 ErrPageTokenInvalid 的错误，调用方从第一页重新查询。
type TenantStateSource interface {
	ListTenantStates(ctx context.Context, pageToken string, pageSize int) (TenantPage, error)
}

// TenantStateMetrics 记录租户状态事件与全量重建（data.Metrics 实现）。
type TenantStateMetrics interface {
	TenantStateEvent(result string)
	TenantStateLag(seconds float64)
	TenantStateRebuild(trigger, result string, seconds float64)
}

// AuditPublisher 同步发布一条代租户审计并等待 PubAck（ADR-0032）；NATS 未连接或发布失败返回错误。
type AuditPublisher interface {
	PublishDelegationAudit(ctx context.Context, rec DelegationAuditRecord) error
}

// DelegationMetrics 记录代租户审计发布结果（data.Metrics 实现）。
type DelegationMetrics interface {
	DelegationAudit(ok bool)
}

// DelegationAuditRecord 是代租户读操作的审计记录（ADR-0032 约定 3）；data 层转换为 iot.event.v1.AuditRecord。
type DelegationAuditRecord struct {
	// ID 为记录 ID（UUIDv7，与 OccurTime 同一次时钟读数），同时是 ce-id 与 Nats-Msg-Id。
	ID uuid.UUID
	// OccurTime 为发生时间（毫秒精度）。
	OccurTime time.Time
	// TenantID 为目标租户（被访问数据所属租户，等于 ce-tenant）。
	TenantID uuid.UUID
	// ActorID、ActorTenantID、SessionID 为 padm 用户、其本人租户（htid）与会话。
	ActorID       string
	ActorTenantID string
	SessionID     string
	// Method 为 RPC 全名；Permission 为 AuthRule 的权限码。
	Method     string
	Permission string
	// Action 为动作（与 subject 末段一致）。
	Action string
	// ResourceType、ResourceName 为路由模板与路径变量。
	ResourceType string
	ResourceName string
	// Succeeded 为后端结果；失败时 ErrorReason 为错误 reason。
	Succeeded   bool
	ErrorReason string
	// RequestID、TraceID、ClientIP 照填（客户端 IP 为 SEC-67 还原结果）。
	RequestID string
	TraceID   string
	ClientIP  string
}
