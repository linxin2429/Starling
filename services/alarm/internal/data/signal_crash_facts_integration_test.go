//go:build integration

package data_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/service"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

type alarmCrashFacts struct {
	SignalID, CursorID, KeyID, ChangeID, CandidateID               string
	Requests, Signals, Instances, Occurrences, Candidates, Changes int64
	Dispatches, Notices, Events, Intents                           int64
	Opened, NoticesQueued, Deliveries, OtherRecords                int64
	PendingDispatch                                                bool
	Generation                                                     int64
}

func (s alarmCrashFacts) check(t *testing.T, requests int64, issued bool, deliveries int64) {
	t.Helper()
	for _, id := range []string{s.SignalID, s.CursorID, s.KeyID, s.ChangeID, s.CandidateID} {
		require.True(t, biz.IsID(id))
	}
	var sent int64
	if issued {
		sent = 1
	}
	require.Equal(t, alarmCrashFacts{
		SignalID: s.SignalID, CursorID: s.CursorID, KeyID: s.KeyID, ChangeID: s.ChangeID, CandidateID: s.CandidateID,
		Requests: requests, Signals: 1, Instances: 1, Occurrences: 1, Candidates: 1, Changes: 1,
		Dispatches: 1, PendingDispatch: !issued, Generation: sent, Notices: sent, Events: 1, Intents: sent,
		Opened: 1, NoticesQueued: sent, Deliveries: deliveries,
	}, s)
}

// 同时验证各表全量计数和同一动作的关联内容，防止只按预期 ID 查询漏掉第二个实例或重复意图。
func inspectAlarmCrash(t *testing.T, r *data.Repository, req *alarmv1.ApplySignalRequest, alarmID string) alarmCrashFacts {
	t.Helper()
	var facts alarmCrashFacts
	var stored biz.StoredSignal
	var pos biz.Position
	var incident biz.Incident
	var body, digest []byte
	s := req.GetSignal()
	err := r.InTx(t.Context(), req.GetTenantId(), func(ctx context.Context) error {
		tx := r.App.Conn(ctx)
		if err := tx.Raw(`WITH scope AS (SELECT ?::uuid AS tenant)
			SELECT
			(SELECT count(id) FROM alarm_request WHERE tenant_id=tenant AND method=? AND response IS NOT NULL) AS requests,
			(SELECT count(id) FROM alarm_signal WHERE tenant_id=tenant) AS signals,
			(SELECT count(id) FROM alarm_instance WHERE tenant_id=tenant) AS instances,
			(SELECT count(id) FROM alarm_occurrence WHERE tenant_id=tenant) AS occurrences,
			(SELECT count(id) FROM alarm_candidate WHERE tenant_id=tenant) AS candidates,
			(SELECT count(id) FROM alarm_instance_change WHERE tenant_id=tenant) AS changes,
			(SELECT count(id) FROM alarm_work WHERE tenant_id=tenant AND kind='dispatch') AS dispatches,
			(SELECT count(id) FROM alarm_notification WHERE tenant_id=tenant) AS notices,
			(SELECT count(id) FROM mq_outbox WHERE tenant_id=tenant AND ce_type='iot.alarm.instance.changed.v1') AS events,
			(SELECT count(id) FROM mq_outbox WHERE tenant_id=tenant AND ce_type=?) AS intents,
			(SELECT count(id) FROM alarm_record WHERE tenant_id=tenant AND change='RAISED') AS opened,
			(SELECT count(id) FROM alarm_record WHERE tenant_id=tenant AND change='NOTIFICATION') AS notices_queued,
			(SELECT count(id) FROM alarm_record WHERE tenant_id=tenant AND change='DELIVERY') AS deliveries,
			(SELECT count(id) FROM alarm_record WHERE tenant_id=tenant
			 AND change NOT IN ('RAISED','NOTIFICATION','DELIVERY')) AS other_records
			FROM scope`, req.GetTenantId(), alarmv1.InternalService_ApplySignal_FullMethodName,
			mq.CETypeNotificationRequested).Scan(&facts).Error; err != nil {
			return err
		}
		var err error
		stored, err = r.Signal(ctx, s.GetActionId())
		if err != nil {
			return err
		}
		pos, err = r.CursorNext(ctx, stored.CursorID)
		if err != nil {
			return err
		}
		incident, err = r.Incident(ctx, alarmID, biz.Unlocked)
		if err != nil {
			return err
		}
		return tx.Raw(`SELECT ch.event_id,ch.body,ch.digest,c.id,w.generation,w.due_at IS NOT NULL
			FROM alarm_instance_change ch JOIN mq_outbox o ON o.tenant_id=ch.tenant_id AND o.id=ch.event_id
			JOIN alarm_candidate c ON c.tenant_id=ch.tenant_id AND c.alarm_id=ch.alarm_id
			JOIN alarm_work w ON w.tenant_id=c.tenant_id AND w.target_id=c.id AND w.kind='dispatch'
			JOIN alarm_change_counter ctr ON ctr.tenant_id=ch.tenant_id
			WHERE ch.tenant_id=? AND ch.alarm_id=? AND ch.revision=1 AND ch.alarm_change_seq=1
			AND w.lease_until IS NULL AND ctr.last_seq=1 AND ctr.earliest_seq=1 AND c.origin_action_id=?
			AND o.payload=ch.body`, req.GetTenantId(), alarmID, s.GetActionId()).Row().
			Scan(&facts.ChangeID, &body, &digest, &facts.CandidateID, &facts.Generation, &facts.PendingDispatch)
	})
	testutil.OK(t, err)
	facts.SignalID, facts.CursorID, facts.KeyID = stored.ID, stored.CursorID, pos.Key.ID
	require.Equal(t, req.GetRequestId(), stored.RequestID)
	require.True(t, proto.Equal(s, contract.Signal(stored.Signal)))
	expectedDigest, err := biz.Digest(contract.ParseSignal(s))
	require.NoError(t, err)
	require.Equal(t, expectedDigest, stored.Digest)
	require.Equal(t, alarmID, stored.Result.AlarmID)
	require.Equal(t, biz.Applied, stored.Result.Outcome)
	require.Equal(t, alarmID, pos.Key.ActiveAlarmID)
	require.Equal(t, int64(2), pos.Cursor.Next)
	require.Nil(t, pos.Pending)
	require.Equal(t, facts.KeyID, incident.KeyID)
	require.Equal(t, s.GetActionId(), incident.OriginActionID)
	require.Equal(t, s.GetActionId(), incident.LastActionID)
	require.Equal(t, biz.Firing, incident.State)
	require.Equal(t, int64(1), incident.Revision)
	require.Equal(t, int64(1), incident.HitCount)
	require.Equal(t, int64(1), incident.DisplayRevision)
	sum := sha256.Sum256(body)
	require.Equal(t, sum[:], digest)
	var event eventv1.DomainEvent
	require.NoError(t, proto.Unmarshal(body, &event))
	require.Equal(t, facts.ChangeID, event.GetId())
	require.Equal(t, s.GetTenantId(), event.GetTenantId())
	require.Equal(t, alarmID, event.GetAggregateId())
	var changed alarmv1.InstanceChanged
	require.NoError(t, event.GetPayload().UnmarshalTo(&changed))
	require.Equal(t, alarmID, changed.GetAlarmId())
	require.Equal(t, s.GetActionId(), changed.GetActionId())
	require.Equal(t, s.GetMid(), changed.GetMid())
	require.Equal(t, s.GetPolicyId(), changed.GetPolicyId())
	require.Equal(t, int64(1), changed.GetAlarmChangeSeq())
	require.Equal(t, int64(1), changed.GetRevision())
	require.Equal(t, biz.Raised, changed.GetChange())
	return facts
}

func checkAlarmCrashNotification(t *testing.T, r *data.Repository, req *alarmv1.ApplySignalRequest, n biz.Notification) {
	t.Helper()
	var payload []byte
	err := r.InTx(t.Context(), n.TenantID, func(ctx context.Context) error {
		return r.App.Conn(ctx).Raw(`SELECT o.payload FROM alarm_notification n
			JOIN alarm_candidate c ON c.id=n.candidate_id AND c.notification_id=n.id AND c.tenant_id=n.tenant_id
			JOIN mq_outbox o ON o.id=n.outbox_id AND o.tenant_id=n.tenant_id
			WHERE n.tenant_id=? AND n.id=? AND n.action_id=? AND n.outbox_id=? AND n.body=o.payload
			AND c.origin_action_id=? AND o.ce_type=? AND n.request_digest=?`,
			n.TenantID, n.ID, n.ActionID, n.Mid, req.GetSignal().GetActionId(), mq.CETypeNotificationRequested, n.Digest).
			Row().Scan(&payload)
	})
	testutil.OK(t, err)
	require.Equal(t, int64(1), n.Count)
	var msg eventv1.NotificationRequested
	require.NoError(t, proto.Unmarshal(payload, &msg))
	require.Equal(t, n.ID, msg.GetNotificationId())
	require.Equal(t, n.Mid, msg.GetMid())
	require.Equal(t, n.ActionID, msg.GetActionId())
	require.Equal(t, n.BusinessKey, msg.GetBusinessKey())
	require.Equal(t, req.GetSignal().GetMid(), msg.GetCausationMid())
	require.Equal(t, req.GetSignal().GetRootMid(), msg.GetRootMid())
	require.Equal(t, eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM, msg.GetSource())
	digest, err := notifyclient.Digest(&msg)
	require.NoError(t, err)
	require.Equal(t, n.Digest, digest[:])
}

// 用真实消费者及收件事务处理递增、重复、延迟的回执。迟到项使用新 MID，确保经过业务修订比较。
func checkAlarmCrashReceipts(t *testing.T, f *testutil.Fixture, r *data.Repository, n biz.Notification) {
	t.Helper()
	consumers := &service.Consumers{Engine: f.Engine, Inbox: r}
	specs := consumers.Specs()
	var spec *mq.ConsumerSpec
	for i := range specs {
		if specs[i].Durable == "alarm-notify" {
			spec = &specs[i]
			break
		}
	}
	require.NotNil(t, spec)
	require.NotNil(t, spec.Handler)
	queued := &notifyv1.DeliveryChanged{
		Source:         eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM,
		NotificationId: n.ID, ActionId: n.ActionID, BusinessKey: n.BusinessKey, RouteId: n.Route.ID,
		RouteRevision: n.Route.Revision, Revision: 1, UpdatedAt: contract.Stamp(f.Clock.Now()),
		State:  notifyv1.NotificationState_NOTIFICATION_STATE_QUEUED,
		Counts: &notifyv1.DeliveryCounts{Total: 1, Pending: 1},
	}
	first := alarmCrashDelivery(t, f, queued)
	testutil.OK(t, spec.Handler(t.Context(), first))
	f.Clock.Advance(time.Second)
	delivered := proto.CloneOf(queued)
	delivered.Revision, delivered.UpdatedAt = 2, contract.Stamp(f.Clock.Now())
	delivered.State = notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED
	delivered.Counts = &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1}
	last := alarmCrashDelivery(t, f, delivered)
	testutil.OK(t, spec.Handler(t.Context(), last))
	want, err := contract.Receipt(delivered)
	require.NoError(t, err)
	current := notices(t, f, r)
	require.Len(t, current, 1)
	require.Equal(t, want, current[0].Delivery)
	f.Clock.Advance(n.ExpiresAt.Sub(f.Clock.Now()) + time.Second)
	late := alarmCrashDelivery(t, f, queued)
	for _, msg := range []*mq.Delivery{last, first, late} {
		testutil.OK(t, spec.Handler(t.Context(), msg))
		got := notices(t, f, r)
		require.Len(t, got, 1)
		require.Equal(t, want, got[0].Delivery)
		require.True(t, got[0].NextCheck.IsZero())
	}
	var accepted int
	err = r.InTx(t.Context(), n.TenantID, func(ctx context.Context) error {
		return r.App.Conn(ctx).Raw("SELECT count(mid) FROM mq_inbox WHERE consumer=? AND mid IN ?",
			spec.Durable, []string{first.ID(), last.ID(), late.ID()}).Row().Scan(&accepted)
	})
	testutil.OK(t, err)
	require.Equal(t, 3, accepted)
}

func alarmCrashDelivery(t *testing.T, f *testutil.Fixture, result *notifyv1.DeliveryChanged) *mq.Delivery {
	t.Helper()
	id := idgen.New()
	inner, err := anypb.New(result)
	require.NoError(t, err)
	event := &eventv1.DomainEvent{
		Id: id.String(), Source: "notify", Type: "notify.delivery.changed", AggregateId: result.GetNotificationId(),
		AggregateType: "delivery", AggregateVersion: result.GetRevision(), TenantId: f.User.TenantID,
		OccurTime: result.GetUpdatedAt(), Payload: inner,
	}
	msg, err := mq.NewBuilder("notify", f.Clock, idgen.V7{}).Build(t.Context(), &mq.Event{
		ID: id, Type: "iot.notify.delivery.changed.v1", Subject: mq.DomainSubject("notify", "delivery", "changed"),
		Time: result.GetUpdatedAt().AsTime(), Tenant: uuid.MustParse(f.User.TenantID), Payload: event,
	})
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data}}
}
