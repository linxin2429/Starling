package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义分组子领域（T4）的仓储与端口。T6 的设备集合解析在查询池上复用 GroupRepo.GetGroup 读取分组的类型与条件；
// DSL 的 group 字段沿用 T2 的 FilterRefRepo 与编译器。

//go:generate mockgen -source=group_ports.go -destination=mock/mock_group.go -package=mock

// GroupQuery 是分组列表的条件。
type GroupQuery struct {
	// Filter 为 display_name、type 的过滤条件（AND；type 取 TYPE_STATIC / TYPE_DYNAMIC）。
	Filter []listing.FilterCondition
	// DeviceIDs 非空时只列出这些设备都是成员的静态分组（调用方已确认设备对调用方可见）。
	DeviceIDs []uuid.UUID
	// OrderBy 为排序（create_time、display_name）；为空时按 create_time 降序。
	OrderBy []listing.OrderField
	// Page 为分页。
	Page listing.Page
}

// GroupRepo 是分组与静态分组成员的仓储。只返回未删除的分组：不存在、已删除或属于其他租户都返回
// DEVICE_GROUP_NOT_FOUND（metadata device_group）。全部方法只在 Transactor 的事务内工作，所用连接池由构造时的数据层决定。
type GroupRepo interface {
	// GetGroup 读取分组；lock 为 LockUpdate 时 FOR UPDATE（随后修改分组、增删成员或删除分组，第 6.1 节）。
	GetGroup(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*DeviceGroup, error)
	// ListGroups 按条件读取分组（不带 Page 时读取全部）。
	ListGroups(ctx context.Context, tenantID uuid.UUID, q GroupQuery) ([]*DeviceGroup, error)
	// CountGroups 统计满足条件（忽略排序与分页）的分组数。
	CountGroups(ctx context.Context, tenantID uuid.UUID, q GroupQuery) (int64, error)
	// InsertGroup 以 INSERT … ON CONFLICT (tenant_id, display_name) WHERE deleted_at IS NULL DO NOTHING 写入分组（ID、租户、
	// 名称、描述、类型、条件与 created_by 由调用方给出），返回带写入时间的分组；同名时返回 DEVICE_GROUP_NAME_DUPLICATED。
	InsertGroup(ctx context.Context, g *DeviceGroup) (*DeviceGroup, error)
	// UpdateGroup 写入 g 的显示名、描述与条件，revision + 1，返回更新后的分组；改名与已有分组重名时返回
	// DEVICE_GROUP_NAME_DUPLICATED。
	UpdateGroup(ctx context.Context, g *DeviceGroup) (*DeviceGroup, error)
	// DeleteGroup 在已对分组行 FOR UPDATE 的事务内删除分组：按 1000 行分批物理删除成员行，再软删除分组（member_count 归零、
	// revision + 1）。返回删除时的分组。
	DeleteGroup(ctx context.Context, tenantID, id uuid.UUID) (*DeviceGroup, error)
	// DeviceOwners 读取未删除设备的归属（数据范围判定），返回设备 ID → 归属；不存在或已删除的设备不在结果中。lock 为 true 时
	// 按 id 排序 FOR KEY SHARE（成员增删的第一步：与删除设备的 FOR UPDATE 串行化，加锁后复核未删除）。
	DeviceOwners(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, lock bool) (map[uuid.UUID]Owner, error)
	// AddMembers 在已锁定设备行与分组行的事务内加入成员（已是成员的跳过），按实际加入的行数条件更新 member_count（不超过
	// limit，超出返回 QUOTA_EXCEEDED（devices_per_static_group）并计数）。返回实际加入的设备（无序）与操作后的成员数。
	AddMembers(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID, limit int,
	) ([]uuid.UUID, int64, error)
	// RemoveMembers 在已锁定设备行与分组行的事务内移除成员（不是成员的跳过），member_count 减去实际移除的行数。返回实际
	// 移除的设备（无序）与操作后的成员数；成员数不足时返回 INTERNAL（与成员表不一致）。
	RemoveMembers(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID) ([]uuid.UUID, int64, error)
}

// GroupUsageRepo 是租户用量中的分组数（PG-46 原子计数）。必须在业务写入之后调用（第 6.1 节：用量行最后加锁）。
type GroupUsageRepo interface {
	// AddGroups 分组数 + n（不超过 limit），超出返回 QUOTA_EXCEEDED（device_groups_per_tenant）并计数。
	AddGroups(ctx context.Context, tenantID uuid.UUID, n, limit int) error
	// RemoveGroups 分组数 − n；用量行缺失或减少后低于 0 返回 INTERNAL（与分组表不一致）。
	RemoveGroups(ctx context.Context, tenantID uuid.UUID, n int) error
}

// GroupMetrics 是分组用例的业务指标（data.DeviceMetrics 实现）。
type GroupMetrics interface {
	// FilterRejected 记录一次被拒的 DSL（动态分组的条件，rule 为第 5.5.4 节的规则）。
	FilterRejected(rule string)
}
