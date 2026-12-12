//go:build integration

package testutil

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// StatusEventType 是设备状态事件的 ce-type（messaging-nats.md 的事件表）。
const StatusEventType = "iot.device.status.changed.v1"

// Status 是一条合成状态事件的内容（P1 没有状态事件的生产者，device-status 以合成事件验证，设计第 6.6 节）。
type Status struct {
	// TenantID、ProductID、DeviceID 为设备的归属；Tenant 同时作为 ce-tenant 与 subject 的租户段。
	TenantID, ProductID, DeviceID uuid.UUID
	// State 为连接状态，Epoch 为会话 epoch。
	State eventv1.ConnectivityState
	Epoch int64
	// Reason 为变化原因，Protocol 为接入协议。
	Reason   string
	Protocol eventv1.Protocol
	// EventTime 为事件时间（ce-time 与 DeviceEvent.event_time）。
	EventTime time.Time
	// Partitions 为 EVENTS 的分区数（按设备 ID 选择分区，与 processor 一致）。
	Partitions int
}

// StatusEvent 构造合成状态事件：subject iot.evt.{p}.status.{tenant}.{pid}，ce-type iot.device.status.changed.v1，
// 消息体 DeviceEvent（type=STATUS，payload.connectivity），可直接交给 mq.Publisher.Publish。
func StatusEvent(s Status) mq.Event {
	mid := idgen.New()
	p := mq.Partition(s.DeviceID, s.Partitions)
	return mq.Event{
		Subject: mq.EventSubject(p, "status", s.TenantID, s.ProductID),
		Type:    StatusEventType,
		ID:      mid,
		Tenant:  s.TenantID,
		Time:    s.EventTime,
		Payload: &eventv1.DeviceEvent{
			Mid: mid.String(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
			TenantId: s.TenantID.String(), ProductId: s.ProductID.String(), DeviceId: s.DeviceID.String(),
			EventTime: timestamppb.New(s.EventTime), ReceiveTime: timestamppb.New(s.EventTime),
			Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
				State: s.State, Epoch: s.Epoch, Reason: s.Reason, Protocol: s.Protocol,
			}},
		},
	}
}
