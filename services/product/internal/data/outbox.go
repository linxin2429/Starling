package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// Encoder 把领域对象转换为 API 表示（proto 消息），由 service 层按类型注册（service.Codec）：
// 审计前后值（ADR-0028 第 2 条）与需要 service 层转换的事件载荷（tsl.published 的存储 schema，设计第 16 节）。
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

// NewEventPublisher 创建事件发布器；writer 为 outbox.NewWriter(Service: product)；payloads 编码本层不直接处理的载荷
// （ProductChanged、ProductDeleted 由本层编码，其余交给 payloads）。
func NewEventPublisher(d *Data, writer *outbox.Writer, payloads Encoder) *EventPublisher {
	return &EventPublisher{d: d, writer: writer, payloads: payloads}
}

// Publish 实现 biz.EventPublisher。
func (p *EventPublisher) Publish(ctx context.Context, events ...biz.Event) error {
	tx, err := p.d.tx(ctx)
	if err != nil {
		return err
	}
	for _, ev := range events {
		msg, err := p.encode(ctx, ev)
		if err != nil {
			return err
		}
		if err := p.writer.Add(ctx, tx, msg); err != nil {
			return fmt.Errorf("写入事件 %s: %w", msg.Type, err)
		}
	}
	return nil
}

// encode 构造 outbox 事件：ID 同时是 DomainEvent.id、ce-id 与 Nats-Msg-Id。
func (p *EventPublisher) encode(ctx context.Context, ev biz.Event) (mq.Event, error) {
	if ev.TenantID == uuid.Nil || ev.AggregateID == "" || ev.Payload == nil {
		return mq.Event{}, fmt.Errorf("%w: 领域事件缺少租户、聚合 ID 或载荷", mq.ErrInvalidEvent)
	}
	payload, err := p.encodePayload(ev.Payload)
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
		AggregateId:      ev.AggregateID,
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

// EventType 返回 product 领域事件的 ce-type：iot.product.<entity>.<action>.v1。
func EventType(entity, action string) string {
	return "iot." + ServiceName + "." + entity + "." + action + ".v1"
}

// eventActor 返回事件的操作者：显式指定、context 主体或 system:product。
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

// encodePayload 把领域事件载荷转换为 events.proto 中的消息。
func (p *EventPublisher) encodePayload(payload biz.EventPayload) (proto.Message, error) {
	switch e := payload.(type) {
	case biz.ProductChanged:
		return &productv1.ProductChangedPayload{
			ProductKey: e.ProductKey, Revision: e.Revision,
			Change:            productv1.ProductChangedPayload_Change(int32(e.Change)), //nolint:gosec // 取值为固定常量
			ThingModelVersion: e.ThingModelVersion,
		}, nil
	case biz.ProductDeleted:
		return &productv1.ProductDeletedPayload{
			ProductKey: e.ProductKey, DeleteTime: timestamppb.New(e.DeleteTime),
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
