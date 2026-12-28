package data

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"buf.build/go/protovalidate"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

func hintTime() time.Time {
	return time.Date(2026, time.December, 26, 9, 13, 5, 123456000, time.UTC)
}

func hintMessage(t testing.TB, service, topic, typ string, payload proto.Message) *mq.Message {
	t.Helper()
	tenant, err := idgen.Parse(sampleTenant)
	require.NoError(t, err)
	builder := mq.NewBuilder(service, clock.NewFake(hintTime()), idgen.V7{})
	m, err := builder.Build(t.Context(), &mq.Event{
		Subject: mq.RealtimeSubject(tenant, topic), Type: typ, Tenant: tenant, Payload: payload, Time: hintTime(),
	})
	require.NoError(t, err)
	return &mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data}
}

func alarmHint() *eventv1.AlarmUpdate {
	return &eventv1.AlarmUpdate{
		TenantId: sampleTenant, AlarmId: idgen.NewString(), DeviceId: idgen.NewString(), Revision: 3,
		Change: eventv1.AlarmUpdate_CHANGE_COUNT, UpdateTime: timestamppb.New(hintTime()),
	}
}

func inboxHint() *eventv1.InboxUpdate {
	return &eventv1.InboxUpdate{
		TenantId: sampleTenant, UserId: idgen.NewString(), InboxId: idgen.NewString(), Revision: 5,
		Change: eventv1.InboxUpdate_CHANGE_CREATED, UpdateTime: timestamppb.New(hintTime()),
	}
}

func consumeHint(t *testing.T, m *mq.Message, kind biz.Kind, event string) (*biz.Update, *pushv1.ServerFrame) {
	t.Helper()
	r := Realtime{Metrics: recorder(t), Clock: clock.NewFake(hintTime().Add(time.Second))}
	var got *biz.Update
	f := &pushv1.ServerFrame{}
	r.consume(t.Context(), fixtureScope(), m, func(u *biz.Update) {
		got = u
		require.Equal(t, kind, u.Kind)
		require.Equal(t, hintTime(), u.Changed)
		out, err := u.Encode()
		require.NoError(t, err)
		require.Equal(t, event, out.Event)
		require.NotContains(t, string(out.Data), sampleTenant)
		require.NoError(t, protojson.Unmarshal(out.Data, f))
		require.NoError(t, protovalidate.Validate(f))
	})
	require.NotNil(t, got)
	require.Equal(t, 1.0, testutil.ToFloat64(r.Metrics.messages.WithLabelValues(kind.String(), matched)))
	return got, f
}

func TestHintProjection(t *testing.T) {
	require.Equal(t, eventv1.AlarmUpdate_Change_name, pushv1.AlarmUpdate_Change_name)
	require.Equal(t, eventv1.InboxUpdate_Change_name, pushv1.InboxUpdate_Change_name)
	a := alarmHint()
	got, f := consumeHint(t, hintMessage(t, "alarm", "alarm", mq.CETypeAlarmUpdated, a), biz.Alarm, "alarm")
	require.Equal(t, uuid.MustParse(a.GetDeviceId()), got.Device)
	require.True(t, proto.Equal(f.GetAlarm(), &pushv1.AlarmUpdate{
		Alarm: "alarms/" + a.GetAlarmId(), Device: "devices/" + a.GetDeviceId(), Revision: 3,
		Change: pushv1.AlarmUpdate_CHANGE_COUNT, UpdateTime: a.GetUpdateTime(),
	}))
	a.Platform = true
	a.DeviceId = ""
	a.Change = eventv1.AlarmUpdate_CHANGE_RAISED
	got, f = consumeHint(t, hintMessage(t, "alarm", "alarm", mq.CETypeAlarmUpdated, a), biz.PlatformAlarm, "alarm")
	require.Equal(t, uuid.Nil(), got.Device)
	require.True(t, f.GetAlarm().GetPlatform())
	require.Empty(t, f.GetAlarm().GetDevice())
	require.Equal(t, pushv1.AlarmUpdate_CHANGE_RAISED, f.GetAlarm().GetChange())
	for _, change := range []eventv1.InboxUpdate_Change{
		eventv1.InboxUpdate_CHANGE_CREATED, eventv1.InboxUpdate_CHANGE_READ, eventv1.InboxUpdate_CHANGE_DELETED,
	} {
		i := inboxHint()
		i.Change = change
		got, f = consumeHint(t, hintMessage(t, "notify", "inbox", mq.CETypeInboxUpdated, i), biz.Inbox, "inbox")
		require.Equal(t, uuid.MustParse(i.GetUserId()), got.Recipient)
		require.NotContains(t, f.String(), i.GetUserId())
		require.True(t, proto.Equal(f.GetInbox(), &pushv1.InboxUpdate{
			InboxMessage: "inboxMessages/" + i.GetInboxId(), Revision: 5,
			Change: pushv1.InboxUpdate_Change(change), UpdateTime: i.GetUpdateTime(),
		}))
	}
}

func TestRejectHintHeaderMismatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*mq.Message)
	}{
		{"类型错配", func(m *mq.Message) { m.Header[mq.HeaderType] = []string{mq.CETypeAlarmUpdated} }},
		{"主体错配", func(m *mq.Message) { m.Header[mq.HeaderSource] = []string{mq.SourceOf("alarm")} }},
		{"载荷损坏", func(m *mq.Message) { m.Data = []byte{255} }},
		{"提交时间不符", func(m *mq.Message) {
			m.Header[mq.HeaderTime] = []string{hintTime().Add(time.Millisecond).Format(mq.TimeLayout)}
		}},
		{"未注明消息ID", func(m *mq.Message) { delete(m.Header, mq.HeaderID) }},
		{"消息ID与去重ID不同", func(m *mq.Message) { m.Header[mq.HeaderMsgID] = []string{idgen.NewString()} }},
		{"重复类型", func(m *mq.Message) { m.Header[mq.HeaderType] = []string{m.Type(), m.Type()} }},
		{"重复租户", func(m *mq.Message) { m.Header[mq.HeaderTenant] = []string{sampleTenant, sampleTenant} }},
		{"跨租户", func(m *mq.Message) { m.Header[mq.HeaderTenant] = []string{idgen.NewString()} }},
		{"不是protobuf", func(m *mq.Message) { m.Header[mq.HeaderContentType] = []string{"text/plain"} }},
		{"版本不符", func(m *mq.Message) { m.Header[mq.HeaderSpecVersion] = []string{"2.0"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := hintMessage(t, "notify", "inbox", mq.CETypeInboxUpdated, inboxHint())
			tc.mutate(m)
			r := Realtime{Metrics: recorder(t), Clock: clock.NewFake(hintTime())}
			r.consume(t.Context(), fixtureScope(), m, func(*biz.Update) { t.Fatal("不合法的提示进入了会话") })
			require.Equal(t, 1.0, testutil.ToFloat64(r.Metrics.updateDrops.WithLabelValues("inbox", invalid)))
		})
	}
}

func TestRejectHintBodyMismatch(t *testing.T) {
	for _, change := range []func(*eventv1.AlarmUpdate){
		func(a *eventv1.AlarmUpdate) { a.Platform = true },
		func(a *eventv1.AlarmUpdate) { a.DeviceId = "" },
		func(a *eventv1.AlarmUpdate) { a.DeviceId = uuid.Nil().String() },
		func(a *eventv1.AlarmUpdate) { a.DeviceId = uuid.NewV4().String() },
		func(a *eventv1.AlarmUpdate) { a.TenantId = idgen.NewString() },
		func(a *eventv1.AlarmUpdate) { a.AlarmId = uuid.Nil().String() },
		func(a *eventv1.AlarmUpdate) { a.Change = 200 },
		func(a *eventv1.AlarmUpdate) { a.Revision = 0 },
		func(a *eventv1.AlarmUpdate) { a.UpdateTime = nil },
	} {
		a := alarmHint()
		change(a)
		m := hintMessage(t, "alarm", "alarm", mq.CETypeAlarmUpdated, a)
		_, result := fixtureScope().decode(biz.Alarm, m)
		require.Equal(t, invalid, result)
	}
	for _, change := range []func(*eventv1.InboxUpdate){
		func(i *eventv1.InboxUpdate) { i.UserId = uuid.Nil().String() },
		func(i *eventv1.InboxUpdate) { i.UserId = uuid.NewV4().String() },
		func(i *eventv1.InboxUpdate) { i.UserId = "" },
		func(i *eventv1.InboxUpdate) { i.TenantId = idgen.NewString() },
		func(i *eventv1.InboxUpdate) { i.InboxId = "" },
		func(i *eventv1.InboxUpdate) { i.Change = -1 },
		func(i *eventv1.InboxUpdate) { i.Revision = -1 },
		func(i *eventv1.InboxUpdate) { i.UpdateTime = nil },
	} {
		i := inboxHint()
		change(i)
		m := hintMessage(t, "notify", "inbox", mq.CETypeInboxUpdated, i)
		_, result := fixtureScope().decode(biz.Inbox, m)
		require.Equal(t, invalid, result)
	}
}

func TestTaskHintContract(t *testing.T) {
	for _, tc := range []struct {
		svc, kind, collection string
		task                  biz.TaskKind
	}{
		{"rule", "publish", "rulePublishTasks", biz.RulePublish},
		{"rule", "recompute", "ruleRecomputeTasks", biz.RuleRecompute},
		{"alarm", "export", "alarmExportTasks", biz.AlarmExport},
		{"data", "export", "dataExportTasks", biz.DataExport},
	} {
		t.Run(tc.collection, func(t *testing.T) {
			u := &eventv1.TaskUpdate{
				TenantId: sampleTenant, Name: tc.collection + "/" + idgen.NewString(), Service: tc.svc, Kind: tc.kind,
				CreatedBy: "user:" + idgen.NewString(), State: eventv1.TaskUpdate_STATE_RUNNING,
				ProgressPercent: 50, UpdateTime: timestamppb.New(hintTime()),
			}
			msg := hintMessage(t, tc.svc, "task", mq.TaskUpdatedType(tc.svc, tc.kind), u)
			got, f := consumeHint(t, msg, biz.Task, "task")
			require.Equal(t, tc.task, got.TaskKind)
			require.Equal(t, u.GetCreatedBy(), got.Creator)
			require.NotContains(t, f.String(), got.Creator)
			require.Equal(t, u.GetName(), f.GetTask().GetTask())
			r := Realtime{Metrics: recorder(t), Clock: clock.NewFake(hintTime())}
			u.ProgressPercent = 101
			msg.Data = marshal(t, u)
			r.consume(t.Context(), fixtureScope(), msg, func(*biz.Update) { t.Fatal("错误的进度不应下发") })
			require.Equal(t, 1.0, testutil.ToFloat64(r.Metrics.updateDrops.WithLabelValues("task", invalid)))
			u.ProgressPercent = 50
			u.CreatedBy = strings.Replace(u.GetCreatedBy(), "user:", "app:", 1)
			msg.Data = marshal(t, u)
			_, result := fixtureScope().decode(biz.Task, msg)
			require.Equal(t, tc.svc == "rule", result == invalid)
			u.Name = "deviceImportTasks/" + idgen.NewString()
			msg.Data = marshal(t, u)
			_, result = fixtureScope().decode(biz.Task, msg)
			require.Equal(t, invalid, result)
		})
	}
}

func FuzzHintDecoder(f *testing.F) {
	alarm := hintMessage(f, "alarm", "alarm", mq.CETypeAlarmUpdated, alarmHint())
	inbox := hintMessage(f, "notify", "inbox", mq.CETypeInboxUpdated, inboxHint())
	f.Add(true, alarm.Data)
	f.Add(false, inbox.Data)
	f.Add(true, inbox.Data)
	f.Add(false, []byte{0xff})
	f.Fuzz(func(t *testing.T, isAlarm bool, raw []byte) {
		m := *inbox
		if isAlarm {
			m = *alarm
		}
		m.Data = raw
		route := fixtureScope()
		d, result := route.decode(route.kind(m.Subject), &m)
		if result != "" {
			return
		}
		out, err := d.encode()
		require.NoError(t, err)
		fm := &pushv1.ServerFrame{}
		require.NoError(t, protojson.Unmarshal(out.Data, fm))
		if isAlarm {
			require.NotNil(t, fm.GetAlarm())
			require.Equal(t, d.platform, d.device == uuid.Nil())
		} else {
			require.NotNil(t, fm.GetInbox())
			require.NotEqual(t, uuid.Nil(), d.recipient)
		}
	})
}
