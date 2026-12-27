package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件定义 T1 提供、各子领域共用的端口与类型（设计文档第 16、19 节）；各子领域自有的仓储与端口在 <domain>_ports.go 中定义。
// mock 按定义文件分别生成（TEST-18）：各子领域在自己的 <domain>_ports.go 中写 go:generate 指令，生成 mock/mock_<domain>.go。

//go:generate mockgen -source=ports.go -destination=mock/mock_ports.go -package=mock

// ServiceName 是 device 的服务名（created_by 的 system:device、审计与事件的系统操作者）。
const ServiceName = "device"

// PlatformTenantID 是平台租户的固定 ID：平台任务（任务清理）的审计记在它名下（第 8.3 节）。
var PlatformTenantID = uuid.MustParse("00000000-0000-7000-8000-000000000001")

// Transactor 声明事务边界（PG-25）。租户由调用方显式传入：内部接口的租户来自请求参数或产品路由，不来自调用主体。
// fn 内的仓储调用、事件发布与审计写入都加入同一事务；遇到死锁或序列化失败时整体重试（PG-44），fn 必须可重入。
// 业务池、查询池与内部池各有一个实现（wireCtx 的 tx、queryTx、internalTx），仓储须与所用的 Transactor 绑定同一个池。
type Transactor interface {
	// InTx 在租户 tenantID 的读写事务（READ COMMITTED）中执行 fn。
	InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error
	// InReadOnly 在租户 tenantID 的只读事务（READ COMMITTED）中执行 fn（点查询、查看密钥前读取密文）。
	InReadOnly(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error
	// InSnapshot 在租户 tenantID 的只读事务（REPEATABLE READ）中执行 fn：多条查询读取同一快照（列表与截断计数）。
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

// RateLimiter 是按租户的限流端口（每副本，D16）：批量类操作每次扣 1，密钥操作按设备数扣 n。超出时返回 RATE_LIMITED
// （metadata retry_after_ms），不产生副作用；调用方在进入事务之前判定。
type RateLimiter interface {
	AllowN(ctx context.Context, tenantID uuid.UUID, n int) error
}

// QueryOp 是按租户计数的范围查询类别（iot_device_query_rejections_total 的 op 标签）。
type QueryOp string

// 范围查询类别：北向的 DSL 列表与计数、设备集合解析分别计数（D16）。
const (
	QueryOpList    QueryOp = "list"
	QueryOpTargets QueryOp = "targets"
)

// QueryLimiter 是按租户的范围查询并发端口（D16）：同一租户同一类别同时执行（含等待连接）的查询数达到上限时按到达顺序
// 等待名额，超过等待上限返回 RATE_LIMITED 并计数，ctx 先结束时返回其错误；成功时返回的 release 必须在查询结束后调用
// 一次。
type QueryLimiter interface {
	Acquire(ctx context.Context, tenantID uuid.UUID, op QueryOp) (release func(), err error)
}

// ScopeResolver 把数据范围中的「本部门及下级」展开为全部部门（经 iam 部门展开，带缓存）：返回的过滤条件 IncludeSubOrgs
// 为 false、OrgIDs 为展开后的全部部门，可直接用于 Visible 与 SQL 条件；其他范围原样返回。iam 不可用时返回 UNAVAILABLE。
type ScopeResolver interface {
	Resolve(ctx context.Context, f authz.ScopeFilter) (authz.ScopeFilter, error)
}

// NodeType 是产品的节点类型（取值与 iot.product.v1.NodeType 相同）。
type NodeType int

// 节点类型（第 6.1 节）。
const (
	NodeTypeDirect    NodeType = 1
	NodeTypeGateway   NodeType = 2
	NodeTypeSubDevice NodeType = 3
	NodeTypeEdge      NodeType = 4
	NodeTypeVideo     NodeType = 5
)

// Registrable 判断该节点类型的产品下能否经设备接口登记设备：直连、网关、子设备允许；边缘、视频由 edge、video 登记
// （DEVICE_NODE_TYPE_UNSUPPORTED，D-N-22）。
func (t NodeType) Registrable() bool {
	return t == NodeTypeDirect || t == NodeTypeGateway || t == NodeTypeSubDevice
}

// String 返回节点类型的小写名称（DEVICE_NODE_TYPE_UNSUPPORTED 的 metadata node_type）。
func (t NodeType) String() string {
	switch t {
	case NodeTypeDirect:
		return "direct"
	case NodeTypeGateway:
		return "gateway"
	case NodeTypeSubDevice:
		return "sub_device"
	case NodeTypeEdge:
		return "edge"
	case NodeTypeVideo:
		return "video"
	default:
		return "unspecified"
	}
}

// Product 是设备所需的产品信息（来自 product 的内部接口）。
type Product struct {
	// TenantID 为产品所属租户。
	TenantID uuid.UUID
	// ID 为产品 ID。
	ID uuid.UUID
	// ProductKey 为产品标识。
	ProductKey string
	// NodeType 为节点类型。
	NodeType NodeType
	// Revision 为产品 revision。
	Revision int64
}

// ErrProductNotInCatalog 表示产品不存在、已删除或不属于给定租户（product 返回 PRODUCT_NOT_FOUND）。不是对外错误：
// 调用方按场景映射为 DEVICE_PRODUCT_NOT_FOUND（建设备、导入）或 DEVICE_NOT_FOUND（认证上下文、设备身份）。
var ErrProductNotInCatalog = errors.New("device: 产品不存在或不属于该租户")

// ProductCatalog 读取产品配置（pkg/productclient，ADR-0033）。不存在时返回 ErrProductNotInCatalog；product 不可用等其他错误
// 原样返回（UNAVAILABLE 等），调用方不得把它们当作产品不存在。
type ProductCatalog interface {
	// Product 经缓存读取租户 tenantID 的产品 productID（建设备、导入的快速失败；竞态由产品状态行串行化）。
	Product(ctx context.Context, tenantID, productID uuid.UUID) (Product, error)
	// ProductByKey 经缓存按 productKey 读取产品（租户未知：认证上下文与设备身份，D2）。
	ProductByKey(ctx context.Context, productKey string) (Product, error)
	// VerifyProduct 绕过缓存向 product 核实产品（device-dom-product 写墓碑前，第 6.5 节）。
	VerifyProduct(ctx context.Context, tenantID, productID uuid.UUID) (Product, error)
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

// SystemActor 返回 system:<name> 操作者（device-dom-product 的清理用 SystemActor(ServiceName)，D17）。
func SystemActor(name string) *Actor {
	return &Actor{Type: principal.TypeService, ID: name, DisplayName: name}
}

// AuditEntry 是一条业务审计（ADR-0028，D17）。
type AuditEntry struct {
	// TenantID 为被操作数据所属的租户；任务清理为 PlatformTenantID。
	TenantID uuid.UUID
	// Entity 为实体（subject audit.device.<entity>.<action>）：device、device_group、device_import_task、
	// device_export_task、device_import_upload、device_task。
	Entity string
	// Action 为动作（小写过去式），如 created、updated、deleted、secret_revealed、cleaned。
	Action string
	// ResourceType 为资源类型，如 device.iot/Device。
	ResourceType string
	// ResourceName 为资源名，如 devices/<id>。
	ResourceName string
	// Old 与 New 为变更前后的领域对象（由 service 层注册的编码器转为 API 表示后脱敏）；nil 表示无。
	Old, New any
	// ChangedFields 为变化的字段；为 nil 且前后值都存在时自动比较生成。
	ChangedFields []string
	// ErrorReason 非空表示操作失败，取本次操作的领域错误原因。
	ErrorReason string
	// Actor 显式指定操作者；为 nil 时取 context 中的调用主体。
	Actor *Actor
}

// CreatedBy 返回 context 中调用主体的 created_by / updated_by 值（PG-15，与数据范围 SELF 的比较值相同）；
// 没有主体时返回 system:device。
func CreatedBy(ctx context.Context) string {
	if p, ok := principal.From(ctx); ok {
		if v := authz.CreatedBy(p); v != "" {
			return v
		}
	}
	return "system:" + ServiceName
}
