package biz

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/tsl"
)

// 本文件定义 product 发布的全部领域事件（设计文档第 10 节，载荷契约见 api/proto/iot/product/v1/events.proto）。
// data 层把它们编码为 iot.event.v1.DomainEvent + 载荷，subject 为 dom.product.<entity>.<action>，
// ce-type 为 iot.product.<entity>.<action>.v1。幂等与顺序语义逐事件定义（第 10 节「幂等与顺序语义」）。

// Event 是一条待发布的领域事件。
type Event struct {
	// TenantID 为产品所属租户（ce-tenant）。
	TenantID uuid.UUID
	// AggregateID 为聚合 ID（产品 ID）。
	AggregateID string
	// AggregateVersion 为聚合版本：product.changed / product.deleted 为产品 revision，tsl.published 为物模型版本号。
	AggregateVersion int64
	// Actor 为操作者；为 nil 时取 context 中的调用主体，没有主体时为 system:product。
	Actor *Actor
	// Payload 为载荷。
	Payload EventPayload
}

// EventPayload 是领域事件载荷。
type EventPayload interface {
	// EventName 返回 subject 的实体与动作段（dom.product.<entity>.<action>）。
	EventName() (entity, action string)
	// AggregateType 返回聚合类型。
	AggregateType() string
}

// ProductChange 是 product.changed 的变化类别（取值与 ProductChangedPayload.Change 相同）。
type ProductChange int

// 变化类别（设计第 10 节「每次写操作发布的领域事件」）。
const (
	ChangeCreated             ProductChange = 1
	ChangeUpdated             ProductChange = 2
	ChangeStateChanged        ProductChange = 3
	ChangeThingModelPublished ProductChange = 4
	ChangeTopicClassesChanged ProductChange = 5
	ChangeSecretReset         ProductChange = 6
	ChangeDeleted             ProductChange = 7
	ChangeScriptPublished     ProductChange = 8
)

// ProductChanged 对应 dom.product.product.changed：下游可见配置已变化（缓存失效广播，ADR-0033）。
// AggregateVersion 必须等于 Revision。
type ProductChanged struct {
	// ProductKey 为产品标识。
	ProductKey string
	// Revision 为变化后的产品 revision。
	Revision int64
	// Change 为变化类别。
	Change ProductChange
	// ThingModelVersion 为变化后的最新已发布物模型版本号（0 表示尚未发布）。
	ThingModelVersion int64
}

// EventName 实现 EventPayload。
func (ProductChanged) EventName() (string, string) { return "product", "changed" }

// AggregateType 实现 EventPayload。
func (ProductChanged) AggregateType() string { return "product" }

// ProductDeleted 对应 dom.product.product.deleted：产品已软删除（终态）。AggregateVersion 为删除时的产品 revision。
type ProductDeleted struct {
	// ProductKey 为产品标识。
	ProductKey string
	// DeleteTime 为删除时间。
	DeleteTime time.Time
}

// EventName 实现 EventPayload。
func (ProductDeleted) EventName() (string, string) { return "product", "deleted" }

// AggregateType 实现 EventPayload。
func (ProductDeleted) AggregateType() string { return "product" }

// TslPublished 对应 dom.product.tsl.published：发布了新的物模型版本。AggregateVersion 为物模型版本号。
// 载荷携带发布后的台账，由 service 层注册的编码器转换为累积存储 schema（tsl.Ledger → StorageSchema，T3）。
type TslPublished struct {
	// ProductKey 为产品标识。
	ProductKey string
	// Version 为物模型版本号。
	Version int64
	// ContentSHA256 为规范 TSL 文档的 SHA-256（小写十六进制）。
	ContentSHA256 string
	// PublishTime 为发布时间。
	PublishTime time.Time
	// Ledger 为发布后的台账（累积存储列与 prop_ext 属性清单的来源）。
	Ledger *tsl.Ledger
}

// EventName 实现 EventPayload。
func (TslPublished) EventName() (string, string) { return "tsl", "published" }

// AggregateType 实现 EventPayload。
func (TslPublished) AggregateType() string { return "product_tsl" }
