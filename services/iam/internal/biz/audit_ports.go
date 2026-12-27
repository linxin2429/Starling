package biz

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 本文件定义审计落库（iam-audit 消费者）与审计日志、登录日志查询的领域模型与端口（T6，设计第 6.6、6.7、8.2 节），
// 由 internal/data 实现。时间一律为 UTC；可空列在领域模型中以零值表示 NULL（各字段注释写明）。

// AuditActorType 是审计操作者的主体类型（audit_log.actor_type 的落库取值）。
type AuditActorType string

// 审计操作者类型（与表的 CHECK 约束一致）。
const (
	AuditActorUser        AuditActorType = "user"
	AuditActorApp         AuditActorType = "app"
	AuditActorService     AuditActorType = "service"
	AuditActorDevice      AuditActorType = "device"
	AuditActorUnspecified AuditActorType = "unspecified"
)

// LogResult 是审计日志与登录日志的结果列（audit_log.result、login_log.result）的落库取值。
type LogResult string

// 日志结果。
const (
	LogResultSucceeded LogResult = "succeeded"
	LogResultFailed    LogResult = "failed"
)

// 审计落库结果（指标 iot_iam_audit_records_total 的 result 标签）。按处理次数计数（重投会再计，见 AuditIngest.Ingest），
// 只按原记录计数，副本另计 AuditMirrored。
const (
	// AuditIngestInserted 表示原记录新写入。
	AuditIngestInserted = "inserted"
	// AuditIngestDuplicate 表示原记录已存在于本租户（重复投递）。
	AuditIngestDuplicate = "duplicate"
	// AuditIngestTenantMismatch 表示主键 (id, created_at) 已被其他租户的行占用（本租户不可见）；ack 且不写副本。
	AuditIngestTenantMismatch = "duplicate_tenant_mismatch"
	// AuditIngestRejected 表示记录未通过校验或被数据库拒绝（进 DLQ；DLQ 发布或 Term 失败后的重投会再计一次）。
	AuditIngestRejected = "rejected"
)

// AuditCreatedBy 是审计行的 created_by / updated_by（由 iam-audit 写入）。
const AuditCreatedBy = "system:iam"

// ErrAuditRejected 表示审计记录被永久拒绝（校验失败、发生时间不在任何已建分区内、违反表约束）：消费者把它映射为
// mq.Permanent 进 DLQ，不重试。使用时以 fmt.Errorf("%w: <原因>", ErrAuditRejected) 或包装底层错误携带原因，
// 判定用 errors.Is。
var ErrAuditRejected = errors.New("biz: 审计记录被拒绝")

// 查询的未找到错误（proto 没有专用 reason，使用通用 NOT_FOUND）：ID 不是 UUIDv7、不存在或当前租户不可见一律返回。
var (
	ErrAuditLogNotFound = errorx.NotFound(errorx.ReasonNotFound, "审计日志不存在")
	ErrLoginLogNotFound = errorx.NotFound(errorx.ReasonNotFound, "登录日志不存在")
)

// MirrorIDFunc 派生审计记录在目标租户（平台租户）中的副本 ID：确定性、保留源 ID 的时间前缀（server 注入 audit.MirrorID）。
type MirrorIDFunc func(source, targetTenant uuid.UUID) uuid.UUID

// AuditRecord 是一条审计日志（audit_log 一行的领域表示，覆盖全部列）。原记录的 SourceID 与 OriginTenantID 都为
// uuid.Nil；平台租户中的跨租户副本两者都非零（表约束 ck_audit_log_mirror）。
type AuditRecord struct {
	// ID 为审计记录 ID（UUIDv7，等于消息 ce-id；副本为 MirrorIDFunc 派生的 ID）。
	ID uuid.UUID
	// CreatedAt 为发生时间（AuditRecord.occur_time），分区键；与 ID 共同构成主键。
	CreatedAt time.Time
	// TenantID 为所属租户：原记录为被操作数据所属租户，副本为平台租户。
	TenantID uuid.UUID
	// ReceivedAt 为 iam 接收并落库的时间（注入时钟）。
	ReceivedAt time.Time
	// Source 为产生审计的服务名（等于 subject 第 2 段，^[a-z][a-z0-9_]{0,63}$）。
	Source string
	// ActorType 为操作者主体类型。
	ActorType AuditActorType
	// ActorID 为操作者 ID（用户 ID、应用 ID、服务名；≤ 128 字符）。
	ActorID string
	// ActorDisplayName 为操作者显示名；空串表示未知。
	ActorDisplayName string
	// ActorTenantID 为操作者所属租户（代租户时为平台租户）；uuid.Nil 表示 NULL（服务等无租户主体）。
	ActorTenantID uuid.UUID
	// SessionID 为操作者会话 ID（≤ 64 字符）；空串表示 NULL（非用户主体）。
	SessionID string
	// Method 为 gRPC 方法全名；空串表示非 RPC 触发。
	Method string
	// Permission 为方法声明的权限码；空串表示无。
	Permission string
	// Action 为动作（小写过去式，等于 subject 第 4 段，^[a-z][a-z0-9_]{0,63}$）。
	Action string
	// ResourceType 为资源类型（1..128 字符），如 iam.iot/User。
	ResourceType string
	// ResourceName 为资源名（≤ 512 字符）；空串表示无具体资源。
	ResourceName string
	// OldValue 与 NewValue 为变更前后的值（JSON 对象的字节，生产方已脱敏，单值 ≤ 32 KiB）；nil 表示 NULL。
	OldValue, NewValue []byte
	// ChangedFields 为发生变化的字段路径；nil 与空切片都落库为空数组。
	ChangedFields []string
	// Truncated 表示前后值因超过大小上限被截断（is_truncated 列）。
	Truncated bool
	// Result 为操作结果（RESULT_UNSPECIFIED 按成功落库）。
	Result LogResult
	// ErrorReason 为失败时的错误 reason；空串表示成功。
	ErrorReason string
	// RequestID 为请求 ID；空串表示未知。
	RequestID string
	// TraceID 为追踪 ID（W3C trace-id）；空串表示未知。
	TraceID string
	// ClientIP 为客户端 IP；零值表示 NULL。
	ClientIP netip.Addr
	// SourceID 为副本指向的原记录 ID；uuid.Nil 表示原记录。
	SourceID uuid.UUID
	// OriginTenantID 为副本的被操作租户 ID；uuid.Nil 表示原记录。
	OriginTenantID uuid.UUID
	// UpdatedAt 为最后更新时间（只追加表，等于写入时间 ReceivedAt）。
	UpdatedAt time.Time
	// CreatedBy 与 UpdatedBy 为写入主体（AuditCreatedBy）。
	CreatedBy, UpdatedBy string
}

// IsMirror 判断记录是否为平台租户中的跨租户副本。
func (r *AuditRecord) IsMirror() bool { return r.SourceID != uuid.Nil }

// LoginLog 是一条登录日志（login_log 一行的读取表示，覆盖全部列）。写入字段复用 LoginLogEntry：
// At 为 created_at（发生时间，分区键），By 为 created_by，Succeeded 由 result 列转换；可空列的零值约定同 LoginLogEntry。
type LoginLog struct {
	// ID 为登录日志 ID（created_at 时刻的 UUIDv7）。
	ID uuid.UUID
	LoginLogEntry
	// UpdatedAt 与 UpdatedBy 为最后更新时间与主体（只追加表，等于写入时的值）。
	UpdatedAt time.Time
	UpdatedBy string
}

// SessionResourceName 返回关联会话的资源名 users/{user}/sessions/{session}；没有会话或用户时为空串。
func (l *LoginLog) SessionResourceName() string {
	if l.SessionID == uuid.Nil || l.UserID == uuid.Nil {
		return ""
	}
	return "users/" + l.UserID.String() + "/sessions/" + l.SessionID.String()
}

// TimeWindow 是查询的发生时间窗口 [From, To)（UTC）。两类日志的查询都必须带有界窗口（分区裁剪，PG-40、PG-61）。
type TimeWindow struct {
	From, To time.Time
}

// LogCursor 是键集游标：上一页最后一行的 (created_at, id)。列表只返回 (created_at, id) 严格小于游标的行。
type LogCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// AuditLogFilter 是审计日志列表的过滤（AND）；各字段零值表示不按该字段过滤，非零为等值匹配。
type AuditLogFilter struct {
	// Source 匹配 source。
	Source string
	// ActorID 匹配 actor_id。
	ActorID string
	// ResourceType 匹配 resource_type。
	ResourceType string
	// ResourceName 匹配 resource_name。
	ResourceName string
	// Action 匹配 action。
	Action string
	// Result 匹配 result。
	Result LogResult
	// Tenant 为被操作租户（与输出字段 tenant 一致）：等于查询租户时只匹配原记录（origin_tenant_id IS NULL），
	// 其他租户时匹配该租户的副本（origin_tenant_id = Tenant）。
	Tenant uuid.UUID
}

// AuditLogQuery 是审计日志的键集列表查询；结果按 created_at、id 降序。
type AuditLogQuery struct {
	// Window 为发生时间窗口 [From, To)，必填。
	Window TimeWindow
	// After 为键集游标；nil 表示首页。
	After *LogCursor
	// Limit 为本次读取的行数上限（通常为页大小 + 1，用于判断是否还有下一页），须 > 0。
	Limit int
	// Filter 为过滤条件。
	Filter AuditLogFilter
}

// LoginLogFilter 是登录日志列表的过滤（AND）；各字段零值表示不按该字段过滤，非零为等值匹配。
type LoginLogFilter struct {
	// UserID 匹配 user_id。
	UserID uuid.UUID
	// Username 匹配 username（落库值已转小写，调用方传规范化后的值）。
	Username string
	// Event 匹配 event。
	Event LoginEvent
	// Result 匹配 result。
	Result LogResult
	// ClientIP 匹配 client_ip（无索引，只在时间窗口内过滤）。
	ClientIP netip.Addr
}

// LoginLogQuery 是登录日志的键集列表查询；结果按 created_at、id 降序。
type LoginLogQuery struct {
	// Window 为发生时间窗口 [From, To)，必填。
	Window TimeWindow
	// After 为键集游标；nil 表示首页。
	After *LogCursor
	// Limit 为本次读取的行数上限（通常为页大小 + 1），须 > 0。
	Limit int
	// Filter 为过滤条件。
	Filter LoginLogFilter
}

// AuditLogWriter 是 iam-audit 消费者的落库端口（data 实现）。全部方法必须在调用方以 Transactor.InTx(ctx, tenantID, …)
// 开启的读写事务内调用（租户由调用方显式传入：原记录为记录的 tenant_id，副本为平台租户），不得嵌套另一租户的事务。
type AuditLogWriter interface {
	// InsertAuditLog 以 INSERT … ON CONFLICT (id, created_at) DO NOTHING 写入一行（全部字段由调用方填好，
	// r.TenantID 须等于事务租户），返回是否新插入；未插入时由调用方用 AuditLogExists 区分重复与跨租户冲突。
	// 发生时间不在任何已建分区内、违反 CHECK 约束（SQLSTATE 23514）或数据异常（SQLSTATE 22 类，如 jsonb 中的 \u0000）
	// 时返回包装了 ErrAuditRejected 的错误；其他数据库错误原样包装返回（按暂时性错误重试）。
	InsertAuditLog(ctx context.Context, r *AuditRecord) (inserted bool, err error)
	// InsertAuditLogs 以一条多行 INSERT … ON CONFLICT (id, created_at) DO NOTHING 写入同一租户的多行，返回新插入的行数。
	// 行数小于 len(rs) 时不指明哪些行冲突，由调用方回滚后逐条写入判定。错误分类同 InsertAuditLog，
	// 任何一行被拒绝时整条语句失败。
	InsertAuditLogs(ctx context.Context, rs []*AuditRecord) (inserted int, err error)
	// AuditLogExists 判断主键 (id, createdAt) 的行在租户 tenantID 内是否存在（同时带 tenant_id 条件与 RLS）。
	AuditLogExists(ctx context.Context, tenantID, id uuid.UUID, createdAt time.Time) (bool, error)
}

// AuditLogReader 是审计日志的查询端口（data 实现）。全部方法必须在租户 tenantID 的事务内调用
// （Transactor.InSnapshot，租户取自调用方），SQL 同时带 tenant_id 条件与时间窗口。
type AuditLogReader interface {
	// GetAuditLog 读取 created_at ∈ [w.From, w.To) 内 ID 为 id 的记录；不存在返回 ErrAuditLogNotFound。
	GetAuditLog(ctx context.Context, tenantID, id uuid.UUID, w TimeWindow) (*AuditRecord, error)
	// ListAuditLogs 按查询列出记录（created_at、id 降序，至多 q.Limit 行）。
	ListAuditLogs(ctx context.Context, tenantID uuid.UUID, q AuditLogQuery) ([]*AuditRecord, error)
}

// LoginLogReader 是登录日志的查询端口（data 实现）。全部方法必须在租户 tenantID 的事务内调用
// （Transactor.InSnapshot，租户取自调用方），SQL 同时带 tenant_id 条件与时间窗口。
type LoginLogReader interface {
	// GetLoginLog 读取 created_at ∈ [w.From, w.To) 内 ID 为 id 的记录；不存在返回 ErrLoginLogNotFound。
	GetLoginLog(ctx context.Context, tenantID, id uuid.UUID, w TimeWindow) (*LoginLog, error)
	// ListLoginLogs 按查询列出记录（created_at、id 降序，至多 q.Limit 行）。
	ListLoginLogs(ctx context.Context, tenantID uuid.UUID, q LoginLogQuery) ([]*LoginLog, error)
}

// AuditMetrics 记录审计落库结果（data.Metrics 满足）。
type AuditMetrics interface {
	// AuditRecord 记录一条原记录的落库结果（AuditIngest* 常量）。
	AuditRecord(result string)
	// AuditMirrored 记录一条写入成功的跨租户副本。
	AuditMirrored()
}
