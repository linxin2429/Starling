package data

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// Encoder 把领域对象转换为 API 表示（proto 消息），由 service 层按类型注册（aip.Codec）：审计前后值（ADR-0028 第 2 条）与
// 本层不直接编码的事件载荷。
type Encoder interface {
	Encode(v any) (proto.Message, error)
}

// EventPublisher 实现 biz.EventPublisher：把领域事件编码为 DomainEvent + 载荷，在当前事务中写入 outbox（MQ-38）。
type EventPublisher struct {
	d        *Data
	writer   *outbox.Writer
	payloads Encoder
}

var _ biz.EventPublisher = (*EventPublisher)(nil)

// NewEventPublisher 创建事件发布器；writer 为 outbox.NewWriter(Service: device)；payloads 编码本层不直接处理的载荷
// （DeviceChanged、DeviceAccessRevoked、DeviceDeleted 由本层编码）。
func NewEventPublisher(d *Data, writer *outbox.Writer, payloads Encoder) *EventPublisher {
	return &EventPublisher{d: d, writer: writer, payloads: payloads}
}

// Publish 实现 biz.EventPublisher。
func (p *EventPublisher) Publish(ctx context.Context, events ...biz.Event) error {
	tx, err := p.d.tx(ctx)
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(events, 1000) {
		messages := make([]mq.Event, len(batch))
		for i, ev := range batch {
			messages[i], err = p.encode(ctx, ev)
			if err != nil {
				return err
			}
		}
		if err := p.writer.AddBatch(ctx, tx, func(yield func(context.Context, mq.Event) bool) {
			for i := range messages {
				if !yield(ctx, messages[i]) {
					return
				}
			}
		}); err != nil {
			return fmt.Errorf("批量写入设备事件: %w", err)
		}
	}
	return nil
}

// encode 构造 outbox 事件：ID 同时是 DomainEvent.id、ce-id 与 Nats-Msg-Id。
func (p *EventPublisher) encode(ctx context.Context, ev biz.Event) (mq.Event, error) {
	if ev.TenantID == uuid.Nil || ev.AggregateID == uuid.Nil || ev.Payload == nil {
		return mq.Event{}, fmt.Errorf("%w: 领域事件缺少租户、聚合 ID 或载荷", mq.ErrInvalidEvent)
	}
	payload, err := p.encodePayload(ev.AggregateID, ev.Payload)
	if err != nil {
		return mq.Event{}, err
	}
	body, err := anypb.New(payload)
	if err != nil {
		return mq.Event{}, fmt.Errorf("打包事件载荷: %w", err)
	}
	entity, action := ev.Payload.EventName()
	id, now := p.d.ids.New(), p.d.now()
	de := &eventv1.DomainEvent{
		Id:               id.String(),
		Type:             ServiceName + "." + entity + "." + action,
		Source:           ServiceName,
		TenantId:         ev.TenantID.String(),
		AggregateType:    ev.Payload.AggregateType(),
		AggregateId:      ev.AggregateID.String(),
		AggregateVersion: ev.AggregateVersion,
		OccurTime:        timestamppb.New(now),
		Actor:            eventActor(ctx, ev.Actor),
		Payload:          body,
	}
	return mq.Event{
		Subject: mq.DomainSubject(ServiceName, entity, action),
		Type:    EventType(entity, action),
		ID:      id,
		Tenant:  ev.TenantID,
		Time:    now,
		Payload: de,
	}, nil
}

// EventType 返回 device 领域事件的 ce-type：iot.device.<entity>.<action>.v1。
func EventType(entity, action string) string {
	return "iot." + ServiceName + "." + entity + "." + action + ".v1"
}

// eventActor 返回事件的操作者：显式指定、context 主体或 system:device。
func eventActor(ctx context.Context, a *biz.Actor) *eventv1.Actor {
	if a != nil {
		return &eventv1.Actor{Type: commonv1.PrincipalType(a.Type), Id: a.ID, DisplayName: a.DisplayName}
	}
	if p, ok := principal.From(ctx); ok {
		return &eventv1.Actor{Type: commonv1.PrincipalType(p.Type), Id: p.ID, DisplayName: p.Name}
	}
	return &eventv1.Actor{
		Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: ServiceName, DisplayName: ServiceName,
	}
}

// encodePayload 把领域事件载荷转换为 events.proto 中的消息；载荷的 device_id 取聚合 ID。
func (p *EventPublisher) encodePayload(deviceID uuid.UUID, payload biz.EventPayload) (proto.Message, error) {
	switch e := payload.(type) {
	case biz.DeviceChanged:
		return &devicev1.DeviceChangedPayload{
			DeviceId: deviceID.String(), ProductId: e.ProductID.String(), ProductKey: e.ProductKey,
			DeviceName: e.DeviceName, Revision: e.Revision,
			Change:             devicev1.DeviceChangedPayload_Change(int32(e.Change)), //nolint:gosec // 取值为固定常量
			CredentialRevision: e.CredentialRevision,
		}, nil
	case biz.DeviceAccessRevoked:
		return &devicev1.DeviceAccessRevokedPayload{
			DeviceId: deviceID.String(), ProductId: e.ProductID.String(), ProductKey: e.ProductKey,
			DeviceName: e.DeviceName,
			Reason:     devicev1.DeviceAccessRevokedPayload_Reason(int32(e.Reason)), //nolint:gosec // 取值为固定常量
			Revision:   e.Revision, CredentialRevision: e.CredentialRevision,
		}, nil
	case biz.DeviceDeleted:
		return &devicev1.DeviceDeletedPayload{
			DeviceId: deviceID.String(), ProductId: e.ProductID.String(), ProductKey: e.ProductKey,
			DeviceName: e.DeviceName, DeleteTime: timestamppb.New(e.DeleteTime),
			Cause: devicev1.DeviceDeletedPayload_Cause(int32(e.Cause)), //nolint:gosec // 取值为固定常量
		}, nil
	default:
		if p.payloads == nil {
			return nil, fmt.Errorf("%w: 事件载荷 %T 没有编码器", mq.ErrInvalidEvent, payload)
		}
		m, err := p.payloads.Encode(payload)
		if err != nil {
			return nil, fmt.Errorf("%w: 编码事件载荷 %T: %w", mq.ErrInvalidEvent, payload, err)
		}
		return m, nil
	}
}
