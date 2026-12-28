package biz

import (
	"time"

	"github.com/google/uuid"
)

// 本文件定义 iam 发布的全部领域事件（设计文档第 10 节，载荷契约见 api/proto/iot/iam/v1/events.proto）。
// data 层把它们编码为 iot.event.v1.DomainEvent + 载荷，subject 为 dom.iam.<entity>.<action>，
// ce-type 为 iot.iam.<entity>.<action>.v1。幂等与顺序语义逐事件定义（aggregate_version 为 0 的事件不得按版本丢弃）。

// Event 是一条待发布的领域事件。
type Event struct {
	// ID 由须关联持久化证据的生产者预留，零值由发布器分配。
	ID uuid.UUID
	// TenantID 为受影响的租户（ce-tenant）。
	TenantID uuid.UUID
	// AggregateID 为聚合 ID（租户 ID、用户 ID、部门 ID、应用 ID）。
	AggregateID string
	// AggregateVersion 为聚合版本；按事件约定，tenant.* 为租户 revision、user.created / deleted 为用户 revision、
	// department.deleted 为部门 revision，其余为 0。
	AggregateVersion int64
	// Actor 为操作者；为 nil 时取 context 中的调用主体，没有主体时为 system:iam。
	Actor *Actor
	// Payload 为载荷。
	Payload EventPayload
}

// EventPayload 是领域事件载荷。
type EventPayload interface {
	// EventName 返回 subject 的实体与动作段（dom.iam.<entity>.<action>）。
	EventName() (entity, action string)
	// AggregateType 返回聚合类型。
	AggregateType() string
}

// TenantCreated 对应 dom.iam.tenant.created。
type TenantCreated struct {
	Code        string
	DisplayName string
	PlanCode    string
	StorageTier StorageTier
	Features    []string
}

// EventName 实现 EventPayload。
func (TenantCreated) EventName() (string, string) { return "tenant", "created" }

// AggregateType 实现 EventPayload。
func (TenantCreated) AggregateType() string { return "tenant" }

// TenantUpdated 对应 dom.iam.tenant.updated（套餐、功能开关或显示名变更）。
type TenantUpdated struct {
	PlanCode      string
	Features      []string
	ChangedFields []string
}

// EventName 实现 EventPayload。
func (TenantUpdated) EventName() (string, string) { return "tenant", "updated" }

// AggregateType 实现 EventPayload。
func (TenantUpdated) AggregateType() string { return "tenant" }

// TenantStateChanged 对应 dom.iam.tenant.disabled / dom.iam.tenant.enabled。
type TenantStateChanged struct {
	TenantEpoch int64
	Disabled    bool
	ChangeTime  time.Time
}

// EventName 实现 EventPayload。
func (e TenantStateChanged) EventName() (string, string) {
	if e.Disabled {
		return "tenant", "disabled"
	}
	return "tenant", "enabled"
}

// AggregateType 实现 EventPayload。
func (TenantStateChanged) AggregateType() string { return "tenant" }

// PermissionChangeReason 是租户版本递增的原因（PermissionChangedPayload.Reason）。
type PermissionChangeReason int

// 租户版本递增的原因。
const (
	PermReasonRolePermissionsChanged PermissionChangeReason = iota + 1
	PermReasonRoleDataScopeChanged
	PermReasonRoleDeleted
	PermReasonDepartmentTreeChanged
	PermReasonRoleTemplateChanged
	PermReasonGrantEpochChanged
)

// String 返回指标标签值。
func (r PermissionChangeReason) String() string {
	switch r {
	case PermReasonRolePermissionsChanged:
		return "role_permissions_changed"
	case PermReasonRoleDataScopeChanged:
		return "role_data_scope_changed"
	case PermReasonRoleDeleted:
		return "role_deleted"
	case PermReasonDepartmentTreeChanged:
		return "department_tree_changed"
	case PermReasonRoleTemplateChanged:
		return "role_template_changed"
	case PermReasonGrantEpochChanged:
		return "grant_epoch_changed"
	default:
		return "unspecified"
	}
}

// PermissionChanged 对应 dom.iam.permission.changed（core 广播，aggregate_version 为 0）。
type PermissionChanged struct {
	PermVersion    int64
	OrgTreeVersion int64
	Reason         PermissionChangeReason
	RoleCodes      []string
}

// EventName 实现 EventPayload。
func (PermissionChanged) EventName() (string, string) { return "permission", "changed" }

// AggregateType 实现 EventPayload。
func (PermissionChanged) AggregateType() string { return "tenant_authz" }

// TokenRevokeReason 是令牌失效的原因（TokenRevokedPayload.Reason），同时决定会话的 revoke_reason。
type TokenRevokeReason int

// 令牌失效的原因。
const (
	RevokeLogout TokenRevokeReason = iota + 1
	RevokeForceLogout
	RevokePasswordChanged
	RevokeUserDisabled
	RevokeUserDeleted
	RevokeRefreshTokenReused
	RevokeSessionLimit
	RevokeUserRolesChanged
	RevokeUserDepartmentChanged
)

// String 返回会话 revoke_reason 与指标标签值。
func (r TokenRevokeReason) String() string {
	switch r {
	case RevokeLogout:
		return "logout"
	case RevokeForceLogout:
		return "force_logout"
	case RevokePasswordChanged:
		return "password_changed"
	case RevokeUserDisabled:
		return "user_disabled"
	case RevokeUserDeleted:
		return "user_deleted"
	case RevokeRefreshTokenReused:
		return "refresh_token_reused"
	case RevokeSessionLimit:
		return "session_limit"
	case RevokeUserRolesChanged:
		return "user_roles_changed"
	case RevokeUserDepartmentChanged:
		return "user_department_changed"
	default:
		return "unspecified"
	}
}

// TokenRevoked 对应 dom.iam.token.revoked（aggregate_version 为 0，apigw 取并集 / 最大值合并）。
type TokenRevoked struct {
	UserID         uuid.UUID
	SessionIDs     []uuid.UUID
	Reason         TokenRevokeReason
	RefreshAllowed bool
	MinUserVersion int64
}

// EventName 实现 EventPayload。
func (TokenRevoked) EventName() (string, string) { return "token", "revoked" }

// AggregateType 实现 EventPayload。
func (TokenRevoked) AggregateType() string { return "user" }

// UserCreated 对应 dom.iam.user.created。
type UserCreated struct {
	UserID       uuid.UUID
	Username     string
	DisplayName  string
	DepartmentID uuid.UUID
}

// EventName 实现 EventPayload。
func (UserCreated) EventName() (string, string) { return "user", "created" }

// AggregateType 实现 EventPayload。
func (UserCreated) AggregateType() string { return "user" }

// UserDeleted 对应 dom.iam.user.deleted。
type UserDeleted struct {
	UserID   uuid.UUID
	Username string
}

// EventName 实现 EventPayload。
func (UserDeleted) EventName() (string, string) { return "user", "deleted" }

// AggregateType 实现 EventPayload。
func (UserDeleted) AggregateType() string { return "user" }

// DepartmentDeleted 对应 dom.iam.department.deleted。
type DepartmentDeleted struct {
	DepartmentID       uuid.UUID
	ParentDepartmentID uuid.UUID
}

// EventName 实现 EventPayload。
func (DepartmentDeleted) EventName() (string, string) { return "department", "deleted" }

// AggregateType 实现 EventPayload。
func (DepartmentDeleted) AggregateType() string { return "department" }

// AppChange 是应用变化类型（AppChangedPayload.Change）。
type AppChange int

// 应用变化类型。
const (
	AppUpdated AppChange = iota + 1
	AppDisabled
	AppEnabled
	AppDeleted
	AppAccessKeyDeleted
	AppAccessKeyRotated
	AppTenantAppsDisabled
)

// AppChanged 对应 dom.iam.app.changed（apigw core 广播，aggregate_version 为 0）。
type AppChanged struct {
	AppID        uuid.UUID
	AccessKeyIDs []string
	Change       AppChange
}

// EventName 实现 EventPayload。
func (AppChanged) EventName() (string, string) { return "app", "changed" }

// AggregateType 实现 EventPayload。
func (AppChanged) AggregateType() string { return "app" }
