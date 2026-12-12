package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件定义 T1 提供、各子领域共用的端口与类型（设计文档第 16、19 节）；各子领域自有的仓储与端口在 <domain>_ports.go 中定义。
// mock 按定义文件分别生成（TEST-18）：各子领域在自己的 <domain>_ports.go 中写 go:generate 指令，生成 mock/mock_<domain>.go。

//go:generate mockgen -source=ports.go -destination=mock/mock_ports.go -package=mock

// PlatformTenantID 是平台租户的固定 ID（设计 D3）：品类的写方法要求操作者租户为它，品类审计记在它名下。
var PlatformTenantID = uuid.MustParse("00000000-0000-7000-8000-000000000001")

// ServiceName 是 product 的服务名（created_by 的 system:product、审计与事件的系统操作者）。
const ServiceName = "product"

// Transactor 声明事务边界（PG-25）。租户由调用方显式传入：内部接口的租户来自请求参数或路由表，不来自调用主体。
// fn 内的仓储调用、事件发布与审计写入都加入同一事务；遇到死锁或序列化失败时整体重试（PG-44），fn 必须可重入。
type Transactor interface {
	// InTx 在租户 tenantID 的读写事务（READ COMMITTED）中执行 fn。
	InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error
	// InSnapshot 在租户 tenantID 的只读事务（REPEATABLE READ）中执行 fn：多条查询读取同一快照（设计第 6.3 节）。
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

// RateLimiter 是按租户的限流端口（物模型计算类操作与发布，D14）：超出时返回 RATE_LIMITED 错误（RESOURCE_EXHAUSTED，
// metadata retry_after_ms），不产生副作用；调用方在进入事务之前判定。
type RateLimiter interface {
	Allow(ctx context.Context, tenantID uuid.UUID) error
}

// Clock 是时间来源（pkg/clock.Clock 满足该接口）。
type Clock interface {
	Now() time.Time
}

// IDGenerator 生成 UUIDv7（pkg/idgen.Generator 满足该接口）。
type IDGenerator interface {
	New() uuid.UUID
}

// Actor 是领域事件与审计的操作者。
type Actor struct {
	// Type 为主体类型。
	Type principal.Type
	// ID 为主体 ID（用户 ID、应用 ID、服务名）。
	ID string
	// DisplayName 为显示名。
	DisplayName string
	// TenantID 为操作者所属租户（代租户时为平台租户）；服务主体为空。
	TenantID string
	// SessionID 为用户主体的会话 ID。
	SessionID string
}

// SystemActor 返回 system:<name> 操作者。
func SystemActor(name string) *Actor {
	return &Actor{Type: principal.TypeService, ID: name, DisplayName: name}
}

// AuditEntry 是一条业务审计（ADR-0028，D16）。
type AuditEntry struct {
	// TenantID 为被操作数据所属的租户；品类为 PlatformTenantID。
	TenantID uuid.UUID
	// Entity 为实体（subject audit.product.<entity>.<action>）：category、product、thing_model_draft、
	// thing_model_version、topic_class。
	Entity string
	// Action 为动作（小写过去式），如 created、updated、deleted、published、copied、secret_revealed。
	Action string
	// ResourceType 为资源类型，如 product.iot/Product。
	ResourceType string
	// ResourceName 为资源名，如 products/<id>。
	ResourceName string
	// Old 与 New 为变更前后的领域对象（由 service 层注册的编码器转为 API 表示后脱敏）；nil 表示无。
	Old, New any
	// ChangedFields 为变化的字段；为 nil 且前后值都存在时自动比较生成。
	ChangedFields []string
	// Actor 显式指定操作者；为 nil 时取 context 中的调用主体。
	Actor *Actor
}

// CreatedBy 返回 context 中调用主体的 created_by / updated_by 值（PG-15）；没有主体时返回 system:product。
func CreatedBy(ctx context.Context) string {
	if p, ok := principal.From(ctx); ok {
		switch p.Type {
		case principal.TypeUser:
			return "user:" + p.ID
		case principal.TypeApp:
			return "app:" + p.ID
		case principal.TypeService:
			return "system:" + p.ID
		default:
		}
	}
	return "system:" + ServiceName
}

// ActorTenantID 返回调用主体的操作者租户（Principal.ActorTenantID：代租户时为平台租户）；没有主体或租户非法时返回 uuid.Nil。
func ActorTenantID(ctx context.Context) uuid.UUID {
	p, ok := principal.From(ctx)
	if !ok {
		return uuid.Nil
	}
	id, err := uuid.Parse(p.ActorTenantID())
	if err != nil {
		return uuid.Nil
	}
	return id
}

// IsPlatformActor 判断调用主体的操作者租户是否为平台租户（品类写方法的前置条件，D3）。
func IsPlatformActor(ctx context.Context) bool {
	return ActorTenantID(ctx) == PlatformTenantID
}
