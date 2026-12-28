package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
)

// 本文件定义内部接口 ResolveDeviceTargets（T6，设计第 6.11 节）的端口。DSL 的引用解析与编译沿用 T2 的 FilterRefRepo 与
// 编译器，分组的类型与条件经 T4 的 GroupRepo.GetGroup 读取（都绑定查询池）。

//go:generate mockgen -source=internal_targets_ports.go -destination=mock/mock_internal_targets.go -package=mock

// DeviceTarget 是设备集合中的一台设备。
type DeviceTarget struct {
	DeviceID  uuid.UUID
	ProductID uuid.UUID
	// DeviceName 与设备 ID 在同一快照内读取，用于组装下行 Topic 和定位会话。
	DeviceName string
	// CreatedAt 为设备的创建时间（DSL 目标与动态分组的键集游标）。
	CreatedAt time.Time
	// Disabled 与创建时间、身份一并读取，已禁用的设备不从管理可见范围中过滤。
	Disabled bool
	// Connectivity 按需读取，已查明无连接记录时取空对象，未请求时为 nil。
	Connectivity *Connectivity
}

// CurrentDepartments 直接查询 iam 主库，禁止使用可能过期的展开缓存。
type CurrentDepartments interface {
	ExpandDepartments(ctx context.Context, tenantID string, departmentIDs []string) ([]string, int64, error)
}

// TargetRepo 是设备集合的范围查询（查询池，语句超时 query.statement_timeout）。条件一律为租户 AND 未删除 AND 数据范围
// AND 目标条件；scope 须已经 ScopeResolver 展开。在 Transactor 的事务内工作。
type TargetRepo interface {
	// ListTargets 按 (created_at, id) 升序读取满足条件的设备，after 为键集游标（nil 从头开始），至多 limit 条。
	ListTargets(ctx context.Context, tenantID uuid.UUID, filter *DeviceFilter, scope authz.ScopeFilter,
		after *DeviceCursor, limit int32) ([]DeviceTarget, error)
	// ListGroupMembers 按成员表 (group_id, device_id) 的顺序读取静态分组中的设备，after 为上一页最后一台设备的 ID
	// （uuid.Nil 从头开始），至多 limit 条。
	ListGroupMembers(ctx context.Context, tenantID, groupID uuid.UUID, scope authz.ScopeFilter, after uuid.UUID,
		limit int32) ([]DeviceTarget, error)
	// DevicesByIDs 返回 ids 中存在、未删除且在范围内的设备（设备 ID → 设备）。
	DevicesByIDs(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, scope authz.ScopeFilter,
	) (map[uuid.UUID]DeviceTarget, error)
	// ConnectedTargets 与 DevicesByIDs 采用相同的对象过滤，并在同一快照读取连接状态。
	ConnectedTargets(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, scope authz.ScopeFilter,
	) (map[uuid.UUID]DeviceTarget, error)
	// DevicesByNames 返回产品 productID 下 names 中存在、未删除且在范围内的设备（deviceName → 设备）。
	DevicesByNames(ctx context.Context, tenantID, productID uuid.UUID, names []string, scope authz.ScopeFilter,
	) (map[string]DeviceTarget, error)
}

// TargetGroupReader 读取分组的类型与动态条件（data.GroupRepo 实现，绑定查询池）。
type TargetGroupReader interface {
	// GetGroup 读取分组；不存在、已删除或属于其他租户返回 DEVICE_GROUP_NOT_FOUND（metadata device_group）。
	GetGroup(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*DeviceGroup, error)
}

// TargetMetrics 是设备集合解析的业务指标（data.DeviceMetrics 实现）。
type TargetMetrics interface {
	// FilterRejected 记录一次被拒的 DSL（rule 为第 5.5.4 节的规则）。
	FilterRejected(rule string)
	// QueryTimedOut 记录一次范围查询超时（op 取 QueryTimeoutTargets）。
	QueryTimedOut(op string)
}
