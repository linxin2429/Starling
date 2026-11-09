package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 本文件定义 T1 提供、各子领域共用的端口（设计文档第 16、19 节）；各子领域自有的仓储与端口在 <domain>_ports.go 中定义。

// PlatformTenantID 是平台租户的固定 ID（设计 D3）。
var PlatformTenantID = uuid.MustParse("00000000-0000-7000-8000-000000000001")

// PlatformTenantCode 是平台租户的编码（保留，普通租户不得使用）。
const PlatformTenantCode = "platform"

// Transactor 声明事务边界（PG-25）。租户由调用方显式传入：登录、刷新、创建租户、审计消费等路径的租户不来自调用主体。
// fn 内的仓储调用、事件发布与审计写入都加入同一事务；遇到死锁或序列化失败时整体重试（PG-44），fn 必须可重入。
type Transactor interface {
	// InTx 在租户 tenantID 的读写事务（READ COMMITTED）中执行 fn。
	InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error
	// InSnapshot 在租户 tenantID 的只读事务（REPEATABLE READ）中执行 fn：同一快照读取结果与版本（设计第 5.3 节）。
	InSnapshot(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error
}

// EventPublisher 在当前事务中写入领域事件（outbox，与业务数据同成同败，MQ-38）。必须在 Transactor 的事务内调用。
type EventPublisher interface {
	Publish(ctx context.Context, events ...Event) error
}

// Auditor 在当前事务中写入业务审计（经 outbox 发布到 AUDIT 流，ADR-0028）。必须在 Transactor 的事务内调用。
type Auditor interface {
	Record(ctx context.Context, entries ...AuditEntry) error
}

// Actor 是领域事件与审计的操作者。
type Actor struct {
	// Type 为主体类型。
	Type principal.Type
	// ID 为主体 ID（用户 ID、应用 ID、服务名；system:* 操作者为名称，如 iam-cli）。
	ID string
	// DisplayName 为显示名。
	DisplayName string
	// TenantID 为操作者所属租户（代租户时为平台租户）；服务主体为空。
	TenantID string
	// SessionID 为用户主体的会话 ID。
	SessionID string
}

// SystemActor 返回 system:<name> 操作者（目录同步 iam、引导 iam-bootstrap、种子 iam-seed、运维子命令 iam-cli）。
func SystemActor(name string) *Actor {
	return &Actor{Type: principal.TypeService, ID: name, DisplayName: name}
}

// UserActor 返回被认证用户作为操作者（匿名认证方法，如 ChangeExpiredPassword，ADR-0028 第 2 条）。
func UserActor(tenantID, userID uuid.UUID, displayName string, sessionID uuid.UUID) *Actor {
	a := &Actor{Type: principal.TypeUser, ID: userID.String(), DisplayName: displayName, TenantID: tenantID.String()}
	if sessionID != uuid.Nil {
		a.SessionID = sessionID.String()
	}
	return a
}

// AuditEntry 是一条业务审计（ADR-0028）。
type AuditEntry struct {
	// TenantID 为被操作数据所属的租户；不针对任何租户的平台运维填 PlatformTenantID。
	TenantID uuid.UUID
	// Entity 为实体（subject audit.iam.<entity>.<action>）：tenant、security_policy、user、session、department、role、
	// app、access_key、catalog。
	Entity string
	// Action 为动作（小写过去式），如 created、updated、deleted、disabled。
	Action string
	// ResourceType 为资源类型，如 iam.iot/User。
	ResourceType string
	// ResourceName 为资源名，如 users/<id>。
	ResourceName string
	// Old 与 New 为变更前后的领域对象（由 service 层注册的编码器转为 API 表示后脱敏）；nil 表示无。
	Old, New any
	// ChangedFields 为变化的字段；为 nil 且前后值都存在时自动比较生成。
	ChangedFields []string
	// Actor 显式指定操作者；为 nil 时取 context 中的调用主体。
	Actor *Actor
}

// Clock 是时间来源（pkg/clock.Clock 满足该接口）。
type Clock interface {
	Now() time.Time
}

// IDGenerator 生成 UUIDv7（pkg/idgen.Generator 满足该接口）。
type IDGenerator interface {
	New() uuid.UUID
}

// CreatedBy 返回 context 中调用主体的 created_by / updated_by 值（PG-15）；没有主体时返回 system:iam。
func CreatedBy(ctx context.Context) string {
	if p, ok := principal.From(ctx); ok {
		if v := principalCreatedBy(p); v != "" {
			return v
		}
	}
	return "system:iam"
}

// ActorCreatedBy 返回操作者的 created_by 值。
func ActorCreatedBy(a *Actor) string {
	if a == nil {
		return "system:iam"
	}
	switch a.Type {
	case principal.TypeUser:
		return "user:" + a.ID
	case principal.TypeApp:
		return "app:" + a.ID
	default:
		return "system:" + a.ID
	}
}

func principalCreatedBy(p *principal.Principal) string {
	switch p.Type {
	case principal.TypeUser:
		return "user:" + p.ID
	case principal.TypeApp:
		return "app:" + p.ID
	case principal.TypeService:
		return "system:" + p.ID
	default:
		return ""
	}
}

// Page 是列表分页参数（offset 分页，管理列表）。
type Page struct {
	// Offset 为起始偏移。
	Offset int64
	// Limit 为本次读取的条数（通常比页大小多 1，用于判断是否还有下一页）。
	Limit int32
}

// FilterOp 是过滤比较运算（AIP-160 子集）。
type FilterOp int

// 过滤比较运算。
const (
	OpEq FilterOp = iota + 1
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
)

// FilterCondition 是一个过滤条件：字段 op 值。多个条件之间为 AND。
type FilterCondition struct {
	// Field 为字段名（API 字段名，lower_snake_case），由各列表方法的白名单映射到列。
	Field string
	// Op 为比较运算。
	Op FilterOp
	// Value 为字面值（字符串形式，由映射按列类型解析）。
	Value string
	// Prefix 为 true 表示前缀匹配（字符串值以 * 结尾，只能与 OpEq 组合）。
	Prefix bool
}

// OrderField 是排序字段。
type OrderField struct {
	// Field 为字段名（API 字段名），由白名单映射到列。
	Field string
	// Desc 为 true 时降序。
	Desc bool
}

// ListQuery 是管理列表的通用查询参数。
type ListQuery struct {
	// Filter 为过滤条件（AND）。
	Filter []FilterCondition
	// OrderBy 为排序字段；为空时使用各列表的默认排序。
	OrderBy []OrderField
	// Page 为分页。
	Page Page
}

// LoginSubject 标识登录状态（验证码、失败计数、锁标记）的主体：租户键 + 登录名。
// 租户不存在时 TenantID 为零值，data 以 HMAC(租户编码) 作为租户键，与存在的租户对称（设计第 8.5 节）。
type LoginSubject struct {
	TenantID   uuid.UUID
	TenantCode string
	Username   string
}

// LoginStateStore 是 Valkey 中的登录状态（T1 共享端口，设计第 8.5 节）：键中只出现 HMAC 后的租户键、登录名与 IP。
// Valkey 不可用时返回的错误满足 IsStateUnavailable，调用方按设计第 6.1 节降级。
type LoginStateStore interface {
	// SaveCaptcha 保存验证码答案（只存 HMAC），ttl 后失效。
	SaveCaptcha(ctx context.Context, captchaID, answer string, ttl time.Duration) error
	// VerifyCaptcha 一次性校验验证码（GETDEL + 常量时间比较）；不存在、已用或错误返回 false。
	VerifyCaptcha(ctx context.Context, captchaID, answer string) (bool, error)
	// Failures 返回登录名维度的失败计数。
	Failures(ctx context.Context, s LoginSubject) (int, error)
	// AddFailure 递增登录名维度的失败计数（首次设置 window 过期），返回递增后的值。
	AddFailure(ctx context.Context, s LoginSubject, window time.Duration) (int, error)
	// IPFailures 返回 IP 维度的失败计数（只用于触发验证码）。
	IPFailures(ctx context.Context, ip string) (int, error)
	// AddIPFailure 递增 IP 维度的失败计数（15 分钟窗口），返回递增后的值。
	AddIPFailure(ctx context.Context, ip string) (int, error)
	// LockedUntil 返回锁标记的解锁时间；未锁定时 ok 为 false。
	LockedUntil(ctx context.Context, s LoginSubject) (until time.Time, ok bool, err error)
	// Lock 写锁标记（TTL 为到 until 的剩余时间）并在同一步删除失败计数。
	Lock(ctx context.Context, s LoginSubject, until time.Time) error
	// ClearFailures 删除失败计数（登录成功）。
	ClearFailures(ctx context.Context, s LoginSubject) error
	// Unlock 删除锁标记与失败计数（UnlockUser、iam user unlock、删除用户）。
	Unlock(ctx context.Context, s LoginSubject) error
}

// ErrStateUnavailable 表示 Valkey 登录状态不可用（data 把连接错误包装为它）。
var ErrStateUnavailable = errors.New("biz: 登录状态存储不可用")

// IsStateUnavailable 判断错误是否表示登录状态存储不可用。
func IsStateUnavailable(err error) bool { return errors.Is(err, ErrStateUnavailable) }

// noopMetrics 是未注入指标时使用的空实现（测试与工具子命令）。
type noopMetrics struct{}

func (noopMetrics) VersionBumped(string, string) {}
func (noopMetrics) SessionsRevoked(string, int)  {}
func (noopMetrics) CatalogSynced(string)         {}
