//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// 启动后台进程前经过业务事务准备真实记录。通知只写入隔离的本地 NATS。
func seedAlarm(t *testing.T, c *conf.Config, f *testutil.Fixture) string {
	t.Helper()
	f.Clock = clock.NewFake(clock.Real().Now().UTC().Truncate(time.Microsecond).Add(-3 * time.Second))
	f.Engine.Clock = f.Clock
	app, err := db.Open(t.Context(), c.DB, db.WithClock(f.Clock))
	require.NoError(t, err)
	defer app.Close()
	platform, err := db.Open(t.Context(), c.DBPlatform, db.WithClock(f.Clock))
	require.NoError(t, err)
	defer platform.Close()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "alarm", Clock: f.Clock, IDs: idgen.V7{}})
	recorder, err := audit.NewRecorder("alarm", writer, audit.WithClock(f.Clock))
	require.NoError(t, err)
	repo := &data.Repository{App: app, Platform: platform, Clock: f.Clock, Writer: writer, Audit: recorder}
	require.NoError(t, repo.EnableScanAudit(idgen.NewString()))
	defer func() { require.NoError(t, repo.CloseScanAudit(t.Context())) }()
	f.Engine.Store = repo
	def := f.Definition()
	def.NotifyClear = false
	p := f.Publish(t, f.Create(t, biz.Policy, def))
	id := f.Apply(t, f.Signal(p, 1, biz.Raise)).AlarmID
	f.Drain(t)
	f.Clock.Advance(time.Second)
	f.Apply(t, f.Signal(p, 2, biz.Clear))
	f.Drain(t)
	return id
}

func receiptEvent(ctx context.Context, t *testing.T, n *eventv1.NotificationRequested) *nats.Msg {
	t.Helper()
	at := clock.Real().Now().UTC().Truncate(time.Millisecond)
	id := idgen.New()
	payload, err := anypb.New(&notifyv1.DeliveryChanged{
		Source: n.GetSource(), NotificationId: n.GetNotificationId(), ActionId: n.GetActionId(),
		BusinessKey: n.GetBusinessKey(), RouteId: n.GetRouteId(), RouteRevision: n.GetRouteRevision(),
		Revision: 1, UpdatedAt: timestamppb.New(at), State: notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED,
		Counts: &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1},
	})
	require.NoError(t, err)
	ev := &eventv1.DomainEvent{
		Id: id.String(), Source: "notify", Type: "notify.delivery.changed",
		AggregateId: n.GetNotificationId(), AggregateType: "delivery", AggregateVersion: 1,
		TenantId: n.GetTenantId(), OccurTime: timestamppb.New(at), Payload: payload,
	}
	m, err := mq.NewBuilder("notify", clock.Real(), idgen.V7{}).Build(ctx, &mq.Event{
		ID: id, Type: "iot.notify.delivery.changed.v1", Subject: mq.DomainSubject("notify", "delivery", "changed"),
		Time: at, Tenant: uuid.MustParse(n.GetTenantId()), Payload: ev,
	})
	require.NoError(t, err)
	return m
}

func verifyDelivery(ctx context.Context, t *testing.T, cfg *conf.Config, f *testutil.Fixture,
	cli v1.AlarmServiceClient, id string,
) {
	t.Helper()
	conn, err := nats.Connect(cfg.NATS.Servers[0])
	require.NoError(t, err)
	defer conn.Close()
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	stream, err := js.Stream(ctx, mq.StreamNotify)
	require.NoError(t, err)
	subject := mq.NotifySubject(uuid.MustParse(f.User.TenantID), "request")
	var request eventv1.NotificationRequested
	require.Eventually(t, func() bool {
		m, err := stream.GetLastMsgForSubject(ctx, subject)
		return err == nil && proto.Unmarshal(m.Data, &request) == nil
	}, 12*time.Second, 100*time.Millisecond)
	require.Equal(t, f.RouteID, request.GetRouteId())
	require.Equal(t, eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM, request.GetSource())
	msg := receiptEvent(ctx, t, &request)
	ack, err := js.PublishMsg(ctx, msg)
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	query := &v1.ListAlarmRecordsRequest{AlarmId: id, StartTime: timestamppb.New(f.Clock.Now().Add(-time.Minute))}
	require.Eventually(t, func() bool {
		query.EndTime = timestamppb.New(clock.Real().Now())
		records, err := cli.ListAlarmRecords(ctx, query)
		if err != nil {
			return false
		}
		for _, rec := range records.GetAlarmRecords() {
			if rec.GetChange() == "DELIVERY" && rec.GetNotificationId() == request.GetNotificationId() {
				return true
			}
		}
		return false
	}, 12*time.Second, 100*time.Millisecond)
}
