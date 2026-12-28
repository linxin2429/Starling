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
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// ServiceName 是 iam 的服务名（ce-source /iot/iam、subject 第 2 段、审计 source）。
const ServiceName = "iam"

// EventPublisher 实现 biz.EventPublisher：把领域事件编码为 DomainEvent + 载荷，在当前事务中写入 outbox（MQ-38）。
type EventPublisher struct {
	d      *Data
	writer *outbox.Writer
}

var _ biz.EventPublisher = (*EventPublisher)(nil)

// NewEventPublisher 创建事件发布器；writer 为 outbox.NewWriter(Service: iam)。
func NewEventPublisher(d *Data, writer *outbox.Writer) *EventPublisher {
	return &EventPublisher{d: d, writer: writer}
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
	if ev.TenantID == uuid.Nil || ev.Payload == nil {
		return mq.Event{}, fmt.Errorf("%w: 领域事件缺少租户或载荷", mq.ErrInvalidEvent)
	}
	payload, err := encodePayload(ev.Payload)
	if err != nil {
		return mq.Event{}, err
	}
	body, err := anypb.New(payload)
	if err != nil {
		return mq.Event{}, fmt.Errorf("打包事件载荷: %w", err)
	}
	entity, action := ev.Payload.EventName()
	id, now := ev.ID, p.d.now()
	if id == uuid.Nil {
		id = p.d.ids.New()
	}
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

// EventType 返回 iam 领域事件的 ce-type：iot.iam.<entity>.<action>.v1。
func EventType(entity, action string) string {
	return "iot." + ServiceName + "." + entity + "." + action + ".v1"
}

// eventActor 返回事件的操作者：显式指定、context 主体或 system:iam。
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
func encodePayload(p biz.EventPayload) (proto.Message, error) {
	switch e := p.(type) {
	case biz.LoginSecuritySample:
		return &eventv1.SecuritySample{
			Kind: eventv1.SecuritySample_KIND_AUTH_FAILURE, Scope: eventv1.SecuritySample_SCOPE_IAM,
			SubjectId:   e.TenantID.String(),
			WindowStart: timestamppb.New(e.WindowStart), WindowEnd: timestamppb.New(e.WindowEnd),
			Value: new(e.Failures), Complete: true,
		}, nil
	case biz.TenantCreated:
		return &iamv1.TenantCreatedPayload{
			Code: e.Code, DisplayName: e.DisplayName, Plan: "plans/" + e.PlanCode,
			StorageTier: iamv1.StorageTier(toInt32(int(e.StorageTier))), Features: e.Features,
		}, nil
	case biz.TenantUpdated:
		return &iamv1.TenantUpdatedPayload{
			Plan: "plans/" + e.PlanCode, Features: e.Features, ChangedFields: e.ChangedFields,
		}, nil
	case biz.TenantStateChanged:
		return &iamv1.TenantStateChangedPayload{
			Disabled: e.Disabled, TenantEpoch: e.TenantEpoch,
			ChangeTime: timestamppb.New(e.ChangeTime),
		}, nil
	case biz.PermissionChanged:
		return &iamv1.PermissionChangedPayload{
			PermVersion: e.PermVersion, OrgTreeVersion: e.OrgTreeVersion, RoleCodes: e.RoleCodes,
			Reason: iamv1.PermissionChangedPayload_Reason(toInt32(int(e.Reason))),
		}, nil
	case biz.TokenRevoked:
		return &iamv1.TokenRevokedPayload{
			UserId: e.UserID.String(), SessionIds: uuidStrings(e.SessionIDs), RefreshAllowed: e.RefreshAllowed,
			MinUserVersion: e.MinUserVersion, Reason: iamv1.TokenRevokedPayload_Reason(toInt32(int(e.Reason))),
		}, nil
	case biz.UserCreated:
		return &iamv1.UserCreatedPayload{
			UserId: e.UserID.String(), Username: e.Username, DisplayName: e.DisplayName,
			DepartmentId: uuidOrEmpty(e.DepartmentID),
		}, nil
	case biz.UserDeleted:
		return &iamv1.UserDeletedPayload{UserId: e.UserID.String(), Username: e.Username}, nil
	case biz.DepartmentDeleted:
		return &iamv1.DepartmentDeletedPayload{
			DepartmentId: e.DepartmentID.String(), ParentDepartmentId: uuidOrEmpty(e.ParentDepartmentID),
		}, nil
	case biz.AppChanged:
		return &iamv1.AppChangedPayload{
			AppId: uuidOrEmpty(e.AppID), AccessKeyIds: e.AccessKeyIDs,
			Change: iamv1.AppChangedPayload_Change(toInt32(int(e.Change))),
		}, nil
	default:
		return nil, fmt.Errorf("%w: 未知的事件载荷 %T", mq.ErrInvalidEvent, p)
	}
}

func uuidStrings(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

func uuidOrEmpty(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}
