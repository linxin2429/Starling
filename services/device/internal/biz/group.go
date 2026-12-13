package biz

import (
	"time"

	"github.com/google/uuid"
)

// 设备分组的领域模型（设计第 5.6 节、D13）。用例见 group_usecase.go，仓储端口见 group_ports.go。

// DeviceGroupResourceType 是分组的资源类型（审计 resource_type）。
const DeviceGroupResourceType = "device.iot/DeviceGroup"

// DeviceGroupCollection 是分组资源名的集合段（deviceGroups/{device_group}，与 DSL 的 group 字段相同）。
const DeviceGroupCollection = groupCollection

// DeviceGroupResourceName 返回分组资源名 deviceGroups/{id}。
func DeviceGroupResourceName(id uuid.UUID) string { return DeviceGroupCollection + "/" + id.String() }

// 审计实体（subject audit.device.device_group.<action>，D17）。
const auditEntityDeviceGroup = "device_group"

// 分组的审计动作（D17）。
const (
	actionGroupCreated        = "created"
	actionGroupUpdated        = "updated"
	actionGroupDeleted        = "deleted"
	actionGroupDevicesAdded   = "devices_added"
	actionGroupDevicesRemoved = "devices_removed"
)

// UpdateDeviceGroup 可更新的字段（update_mask 的顶层路径，第 9.3 节）。
const (
	GroupFieldDisplayName = "display_name"
	GroupFieldDescription = "description"
	GroupFieldFilter      = "filter"
)

// GroupUpdatableFields 是 UpdateDeviceGroup 可更新的全部字段（"*" 全量替换的范围）。
var GroupUpdatableFields = []string{GroupFieldDisplayName, GroupFieldDescription, GroupFieldFilter}

// MaxGroupDevicesPerRequest 是一次成员增删的设备数上限（与 proto 的 max_items 相同）。
const MaxGroupDevicesPerRequest = 500

// GroupType 是分组类型（取值与 DeviceGroup.Type 相同）。
type GroupType int

// 分组类型；创建后不可修改。
const (
	GroupTypeUnspecified GroupType = 0
	GroupTypeStatic      GroupType = 1
	GroupTypeDynamic     GroupType = 2
)

// String 返回类型的 API 枚举名（DEVICE_GROUP_TYPE_MISMATCH 的 metadata type）。
func (t GroupType) String() string {
	switch t {
	case GroupTypeStatic:
		return "TYPE_STATIC"
	case GroupTypeDynamic:
		return "TYPE_DYNAMIC"
	default:
		return "TYPE_UNSPECIFIED"
	}
}

// DeviceGroup 是租户内的设备分组：静态分组维护成员表，动态分组保存规范化的设备检索 DSL（查询时求值）。
type DeviceGroup struct {
	ID       uuid.UUID
	TenantID uuid.UUID
	// DisplayName 为显示名（租户内唯一）。
	DisplayName string
	// Description 为描述，空串表示未设置。
	Description string
	// Type 为分组类型。
	Type GroupType
	// Filter 为动态分组的规范化条件；静态分组为空。
	Filter string
	// MemberCount 为静态分组的全组成员数（含调用方范围外的设备）；动态分组为 0。
	MemberCount int64
	// Revision 为乐观锁版本号（etag）；成员增删不改变它。
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string
}

// Clone 返回分组的拷贝。
func (g *DeviceGroup) Clone() *DeviceGroup {
	out := *g
	return &out
}

// GroupMembershipAudit 是 devices_added 与 devices_removed 审计的新值：本次实际加入或移除的设备（请求顺序）与操作后的
// 成员数（DeviceGroupMembershipAuditSummary）。
type GroupMembershipAudit struct {
	Devices     []uuid.UUID
	MemberCount int64
}

// GroupMembership 是成员增删的结果。
type GroupMembership struct {
	// Changed 为本次实际加入或移除的设备数（已是或不是成员的不计）。
	Changed int
	// MemberCount 为操作后分组的成员数。
	MemberCount int64
}

// GroupNotFound 返回分组不存在、已删除或属于他租户的错误（metadata device_group 为资源名；data 层共用）。
func GroupNotFound(id uuid.UUID) error {
	return ErrDeviceGroupNotFound.WithMetadata("device_group", DeviceGroupResourceName(id))
}

// groupTypeMismatch 返回类型不支持该操作的错误（metadata device_group、type）。
func groupTypeMismatch(g *DeviceGroup) error {
	return ErrDeviceGroupTypeMismatch.WithMetadata("device_group", DeviceGroupResourceName(g.ID), "type",
		g.Type.String())
}
