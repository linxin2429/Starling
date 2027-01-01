package biz

import (
	"time"

	"github.com/google/uuid"
)

// 本文件定义 device 发布的全部领域事件（设计文档第 6.4、10 节，载荷契约见 api/proto/iot/device/v1/events.proto）。
// data 层把它们编码为 iot.event.v1.DomainEvent + 载荷，subject 为 dom.device.<entity>.<action>，
// ce-type 为 iot.device.<entity>.<action>.v1。三种事件的聚合都是设备：aggregate_type 为 device，aggregate_id 为设备 ID。

// Event 是一条待发布的领域事件。
type Event struct {
	// TenantID 为设备所属租户（ce-tenant）。
	TenantID uuid.UUID
	// AggregateID 为聚合 ID（设备 ID），同时写入载荷的 device_id。
	AggregateID uuid.UUID
	// AggregateVersion 为聚合版本：变化后（删除时为删除时）的设备 revision。
	AggregateVersion int64
	// Actor 为操作者；为 nil 时取 context 中的调用主体，没有主体时为 system:device。
	Actor *Actor
	// Payload 为载荷。
	Payload EventPayload
}

// EventPayload 是领域事件载荷。
type EventPayload interface {
	// EventName 返回 subject 的实体与动作段（dom.device.<entity>.<action>）。
	EventName() (entity, action string)
	// AggregateType 返回聚合类型。
	AggregateType() string
}

// aggregateDevice 是设备事件的聚合类型。
const aggregateDevice = "device"

// DeviceChange 是 device.changed 的变化类别（取值与 DeviceChangedPayload.Change 相同）。
type DeviceChange int

// 变化类别（第 6.4 节的表）。
const (
	ChangeCreated     DeviceChange = 1
	ChangeDisabled    DeviceChange = 2
	ChangeEnabled     DeviceChange = 3
	ChangeSecretReset DeviceChange = 4
	ChangeDeleted     DeviceChange = 5
	ChangeTopology    DeviceChange = 6
)

// DeviceChanged 对应 dom.device.device.changed：设备对认证可见的状态已变化（connector 缓存失效广播，ADR-0035）。
// AggregateVersion 必须等于 Revision。
type DeviceChanged struct {
	// ProductID 为产品 ID。
	ProductID uuid.UUID
	// ProductKey 为产品标识。
	ProductKey string
	// DeviceName 为设备名。
	DeviceName string
	// Revision 为变化后的设备 revision。
	Revision int64
	// Change 为变化类别。
	Change DeviceChange
	// CredentialRevision 为变化后的凭证版本。
	CredentialRevision int64
}

// EventName 实现 EventPayload。
func (DeviceChanged) EventName() (string, string) { return "device", "changed" }

// AggregateType 实现 EventPayload。
func (DeviceChanged) AggregateType() string { return aggregateDevice }

// RevokeReason 是 device.access_revoked 的断开原因（取值与 DeviceAccessRevokedPayload.Reason 相同）。
type RevokeReason int

// 断开原因（协议 §11.7 的 disabled / credential_reset / deleted）。
const (
	RevokeDisabled        RevokeReason = 1
	RevokeCredentialReset RevokeReason = 2
	RevokeDeleted         RevokeReason = 3
	RevokeTopoRemoved     RevokeReason = 4
)

// DeviceAccessRevoked 对应 dom.device.device.access_revoked：设备的已建立连接需要断开（禁用、重置密钥、删除）。
// relay 优先发布本事件（outbox.priority_subjects）。AggregateVersion 必须等于 Revision。
type DeviceAccessRevoked struct {
	// ProductID 为产品 ID。
	ProductID uuid.UUID
	// ProductKey 为产品标识。
	ProductKey string
	// DeviceName 为设备名。
	DeviceName string
	// Reason 为断开原因。
	Reason RevokeReason
	// Revision 为变化后的设备 revision。
	Revision int64
	// CredentialRevision 为变化后的凭证版本。
	CredentialRevision int64
}

// EventName 实现 EventPayload。
func (DeviceAccessRevoked) EventName() (string, string) { return "device", "access_revoked" }

// AggregateType 实现 EventPayload。
func (DeviceAccessRevoked) AggregateType() string { return aggregateDevice }

// DeleteCause 是 device.deleted 的删除原因（取值与 DeviceDeletedPayload.Cause 相同）。
type DeleteCause int

// 删除原因。
const (
	CauseUser           DeleteCause = 1
	CauseProductDeleted DeleteCause = 2
)

// DeviceDeleted 对应 dom.device.device.deleted：设备已软删除（终态）。AggregateVersion 为删除时的设备 revision。
type DeviceDeleted struct {
	// ProductID 为产品 ID。
	ProductID uuid.UUID
	// ProductKey 为产品标识。
	ProductKey string
	// DeviceName 为设备名。
	DeviceName string
	// DeleteTime 为删除时间。
	DeleteTime time.Time
	// Cause 为删除原因。
	Cause DeleteCause
}

// EventName 实现 EventPayload。
func (DeviceDeleted) EventName() (string, string) { return "device", "deleted" }

// AggregateType 实现 EventPayload。
func (DeviceDeleted) AggregateType() string { return aggregateDevice }
