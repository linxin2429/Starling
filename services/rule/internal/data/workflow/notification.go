package workflow

import (
	"context"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func freezeNotification(a *wf.Action) error {
	d := a.Dispatch
	n := &eventv1.NotificationRequested{
		Mid: d.ActionID, TenantId: d.TenantID, NotificationId: a.NotificationID,
		Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE, ActionId: d.ActionID,
		BusinessKey: d.ActionID, RouteId: d.DestinationID, RouteRevision: d.TargetRevision,
		OccurredAt: timestamppb.New(a.View.CreatedAt), ExpiresAt: timestamppb.New(d.Deadline),
		RootMid: d.RootMID, CausationMid: d.CausationMID, Hop: d.Hop,
	}
	for _, k := range slices.Sorted(maps.Keys(a.Intent.Inputs)) {
		v := a.Intent.Inputs[k]
		variable := &eventv1.NotificationVariable{Key: k}
		switch v.Type {
		case ruleengine.Int, ruleengine.Enum:
			variable.Value = &eventv1.NotificationVariable_IntegerValue{IntegerValue: v.Int}
		case ruleengine.Date:
			variable.Value = &eventv1.NotificationVariable_TimeValue{TimeValue: timestamppb.New(time.UnixMilli(v.Int))}
		case ruleengine.Resource:
			variable.Value = &eventv1.NotificationVariable_IdValue{IdValue: v.Text}
		case ruleengine.Text:
			variable.Value = &eventv1.NotificationVariable_EnumValue{EnumValue: v.Text}
		default:
			return corrupt()
		}
		n.Variables = append(n.Variables, variable)
	}
	digest, err := notifyclient.Digest(n)
	if err != nil {
		return err
	}
	a.RequestHash = digest[:]
	a.Wire, err = proto.MarshalOptions{Deterministic: true}.Marshal(n)
	return err
}

func (s *Store) notify(ctx context.Context, tx *gorm.DB, a *wf.Action) error {
	d := a.Dispatch
	tenant, err := idgen.Parse(d.TenantID)
	if err != nil {
		return err
	}
	mid, err := idgen.Parse(d.ActionID)
	if err != nil {
		return err
	}
	at := a.View.CreatedAt
	err = one(tx.Exec(`INSERT INTO rule_notification(id,tenant_id,action_id,route_id,route_revision,outbox_id,
        request_digest,status,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)`, a.NotificationID, tenant, mid,
		d.DestinationID, d.TargetRevision, mid, a.RequestHash, wf.Waiting, at, at))
	if err != nil {
		return err
	}
	return s.Writer.Add(ctx, tx, mq.Event{
		ID: mid, Tenant: tenant, Time: at, Subject: mq.NotifySubject(tenant, "request"),
		Type: mq.CETypeNotificationRequested, Data: a.Wire,
	})
}
