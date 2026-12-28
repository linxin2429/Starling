package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/anypb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

// Signals 在业务事务成功后发送可丢的本人实时提示。
type Signals struct{ Publisher *mq.Publisher }

// Inbox 仅包含对应本人及版本，绝不携带站内信正文和来源对象。
func (s Signals) Inbox(ctx context.Context, t uuid.UUID, m *biz.InboxMessage) error {
	change := eventv1.InboxUpdate_CHANGE_CREATED
	switch {
	case !m.DeletedAt.IsZero():
		change = eventv1.InboxUpdate_CHANGE_DELETED
	case !m.ReadAt.IsZero():
		change = eventv1.InboxUpdate_CHANGE_READ
	}
	at := m.UpdatedAt.UTC().Truncate(time.Millisecond)
	return s.Publisher.PublishCore(ctx, mq.Event{
		Subject: mq.RealtimeSubject(t, "inbox"), Type: mq.CETypeInboxUpdated,
		Source: "/iot/notify", Tenant: t, Time: at,
		Payload: &eventv1.InboxUpdate{
			TenantId: t.String(), UserId: m.UserID.String(), InboxId: m.ID.String(),
			Revision: m.Revision, Change: change, UpdateTime: mapping.Timestamp(at),
		},
	})
}

func (s *Store) publishResult(ctx context.Context, t uuid.UUID, n *biz.Notification) error {
	if n.Source == biz.SourceTest {
		return nil
	}
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	snapshot, err := mapping.Result(n)
	if err != nil {
		return err
	}
	payload, err := anypb.New(snapshot)
	if err != nil {
		return err
	}
	id := s.ids.New()
	body := &eventv1.DomainEvent{
		Id: id.String(), Type: "notify.delivery.changed", Source: "notify", TenantId: t.String(),
		AggregateType: "delivery", AggregateId: n.ID.String(), AggregateVersion: n.Revision,
		OccurTime: mapping.Timestamp(n.UpdatedAt), Payload: payload,
		Actor: &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, Id: "notify"},
	}
	return s.writer.Add(ctx, tx, mq.Event{
		Subject: mq.DomainSubject("notify", "delivery", "changed"), Type: "iot.notify.delivery.changed.v1",
		ID: id, Tenant: t, Time: n.UpdatedAt, Payload: body,
	})
}
