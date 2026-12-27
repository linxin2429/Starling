//go:build integration

package server

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/cmdlog"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (r *writerRig) send(t *testing.T, ev mq.Event) mq.PubAck {
	t.Helper()
	ack, err := r.publish.Publish(t.Context(), ev)
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	return ack
}

func (r *writerRig) acked(t *testing.T, ack mq.PubAck, names ...string) {
	t.Helper()
	for _, name := range names {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			n, err := r.conn.ConsumerAckFloor(t.Context(), ack.Stream, name)
			assert.NoError(c, err)
			assert.GreaterOrEqual(c, n, ack.Sequence)
		}, 20*time.Second, 100*time.Millisecond, "等待 %s/%s 进度达到 %d", ack.Stream, name, ack.Sequence)
	}
}

func (r *writerRig) deadLetters(t *testing.T) uint64 {
	t.Helper()
	stream, err := r.conn.JetStream().Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	return info.State.Msgs
}

func (r *writerRig) modelEvent(t *testing.T, version, schemaVersion int64) mq.Event {
	t.Helper()
	v, err := anypb.New(&productv1.TslPublishedPayload{Version: version, StorageSchema: modelColumns(schemaVersion)})
	require.NoError(t, err)
	id := idgen.New()
	typ := "iot.product.tsl.published.v1"
	return mq.Event{
		Subject: mq.DomainSubject("product", "tsl", "published"), Type: typ, Tenant: r.tenant, ID: id, Source: mq.SourceOf("product"),
		Payload: &eventv1.DomainEvent{
			Id: id.String(), AggregateId: r.product.String(), AggregateType: "product_tsl",
			TenantId: r.tenant.String(), Type: typ, AggregateVersion: version, Payload: v,
		},
	}
}

func (r *writerRig) publishModel(t *testing.T, version int64) mq.PubAck {
	t.Helper()
	return r.send(t, r.modelEvent(t, version, version))
}

func (r *writerRig) ensureModel(t *testing.T, version int64) {
	t.Helper()
	r.acked(t, r.publishModel(t, version), service.DomainTSL)
	target := schema.ProductTable("iot_d30", schema.Key{TenantID: r.tenant, ProductID: r.product})
	cols, _, err := (tdengine.Tables{Client: r.admin}).Describe(t.Context(), target)
	require.NoError(t, err)
	require.Len(t, cols, len(modelColumns(version).GetColumns())+1)
	assert.Equal(t, int(modelColumns(version).GetColumns()[1].GetLengthBytes()), cols[2].Width)
}

func (r *writerRig) event(at time.Time) *eventv1.DeviceEvent {
	return &eventv1.DeviceEvent{
		Mid: idgen.NewString(), TenantId: r.tenant.String(), ProductId: r.product.String(), DeviceId: r.device.String(),
		ReceiveTime: timestamppb.Now(), EventTime: timestamppb.New(at),
	}
}

func (r *writerRig) deviceEvent(typ, ce string, ev *eventv1.DeviceEvent) mq.Event {
	return mq.Event{
		ID: uuid.MustParse(ev.GetMid()), Subject: mq.EventSubject(0, typ, r.tenant, r.product),
		Type: ce, Tenant: r.tenant, Payload: ev,
	}
}

func rpm(val int64) *eventv1.PropertyPoint {
	return &eventv1.PropertyPoint{PropertyId: "rpm", Value: &eventv1.PropertyValue{
		Value: &eventv1.PropertyValue_IntValue{IntValue: val},
	}}
}

func textPoint(val string) *eventv1.PropertyPoint {
	return &eventv1.PropertyPoint{PropertyId: "text", Value: &eventv1.PropertyValue{
		Value: &eventv1.PropertyValue_StringValue{StringValue: val},
	}}
}

func (r *writerRig) property(at time.Time, pts ...*eventv1.PropertyPoint) mq.Event {
	for _, p := range pts {
		p.SampleTime = timestamppb.New(at)
	}
	e := r.event(at)
	e.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY
	e.Payload = &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{Points: pts, ThingModelVersion: r.products.version.Load()}}
	return r.deviceEvent(mq.EventTypeProp, mq.CETypePropertyReported, e)
}

func (r *writerRig) query(db, stable string, exprs ...tdx.Expr) *tdx.Query {
	now := time.Now()
	return tdx.NewQuery(db, stable).Select(exprs...).Tenant(idgen.Compact(r.tenant)).Devices(idgen.Compact(r.device)).
		TimeRange(now.Add(-time.Hour), now.Add(time.Minute)).Limit(100)
}

func (r *writerRig) rows(t *testing.T, db, stable string) int {
	t.Helper()
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, r.query(db, stable, tdx.Col("ts")),
		func(row *sql.Rows) (time.Time, error) { var at time.Time; err := row.Scan(&at); return at, err })
	require.NoError(t, err)
	return len(rows)
}

func (r *writerRig) properties(t *testing.T) {
	t.Helper()
	at := time.Now().UTC().Truncate(time.Millisecond).Add(-10 * time.Second)
	first := r.property(at, rpm(75))
	repeat := first
	repeat.MsgID = idgen.NewString()
	events := []mq.Event{first, repeat, r.property(at.Add(-time.Second), rpm(50)), r.property(at, textPoint("cold"))}
	for i := range events {
		r.acked(t, r.send(t, events[i]), service.WriterTD, service.WriterLatest)
	}
	require.Empty(t, r.deadLetters(t))
	stable := schema.ProductTable("iot_d30", schema.Key{TenantID: r.tenant, ProductID: r.product}).Stable
	require.Equal(t, 2, r.rows(t, "iot_d30", stable))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
		assert.NoError(c, err)
		assert.True(c, s.Complete)
		assert.Equal(c, int64(75), s.Values["rpm"].Value.GetIntValue())
		assert.Equal(c, "cold", s.Values["text"].Value.GetStringValue())
	}, 12*time.Second, 100*time.Millisecond)
	// 丢失 Valkey 后首个点不等待回填，回填经 AckFloor 核实后才补齐旧列并标记完整。
	require.NoError(t, r.kv.FlushDB(t.Context()).Err())
	p := r.property(at.Add(time.Second), rpm(100))
	r.acked(t, r.send(t, p), service.WriterLatest, service.WriterTD)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
		assert.NoError(c, err)
		assert.True(c, s.Complete)
		assert.Equal(c, "cold", s.Values["text"].Value.GetStringValue())
		assert.Equal(c, int64(100), s.Values["rpm"].Value.GetIntValue())
	}, 15*time.Second, 100*time.Millisecond)

	// 故意不投递第二次发布：新列及超出原宽度的合法数据应由补偿链路自动建列、加宽。
	r.products.version.Store(2)
	v := rpm(220)
	v.PropertyId = "voltage"
	wide := r.property(at.Add(2*time.Second), textPoint("telemetry-ready"), v)
	r.acked(t, r.send(t, wide), service.WriterTD, service.WriterLatest)
	require.Empty(t, r.deadLetters(t))
	require.Equal(t, 4, r.rows(t, "iot_d30", stable))
	q := r.query("iot_d30", stable, tdx.Col("c_text"), tdx.Col("c_voltage")).WhereAnyNotNull("c_voltage")
	values, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (string, error) {
		var s string
		var n int64
		err := row.Scan(&s, &n)
		return fmt.Sprintf("%s:%d", s, n), err
	})
	require.NoError(t, err)
	require.Equal(t, []string{"telemetry-ready:220"}, values)
	r.ensureModel(t, 2)
}

func (r *writerRig) fixed(t *testing.T) {
	t.Helper()
	e := r.event(time.Now())
	e.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
	e.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "high", Level: "alert", ParamsJson: "{}"}}
	msg := r.deviceEvent(mq.EventTypeEvent, mq.CETypeEventReported, e)
	r.acked(t, r.send(t, msg), service.WriterTD)
	msg.MsgID = idgen.NewString()
	r.acked(t, r.send(t, msg), service.WriterTD)
	assert.Equal(t, 1, r.rows(t, "iot_d30", schema.Events))
	s := r.event(time.Now())
	s.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS
	s.Payload = &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
		State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, Epoch: 1, Node: "n1", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
	}}
	r.acked(t, r.send(t, r.deviceEvent(mq.EventTypeStatus, mq.CETypeStatusChanged, s)), service.WriterTD)
	assert.Equal(t, 1, r.rows(t, "iot_d30", schema.Status))
}

func (r *writerRig) trace(t *testing.T) {
	t.Helper()
	at := time.Now().UTC().Truncate(time.Millisecond)
	sim := r.property(at, rpm(1234))
	ev := sim.Payload.(*eventv1.DeviceEvent)
	ev.Simulated = true
	r.acked(t, r.send(t, sim), service.WriterTD, service.WriterLatest)
	s, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(100), s.Values["rpm"].Value.GetIntValue())
	traces := make([]*eventv1.MessageTrace, 3, 4)
	want := make([]string, len(traces))
	for i := range traces {
		traces[i] = &eventv1.MessageTrace{
			Mid: ev.GetMid(), TenantId: r.tenant.String(), ProductId: r.product.String(), DeviceId: r.device.String(),
			ReceiveTime: timestamppb.New(at), Topic: "/test", Code: 200, Node: "n1", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
			ProcessLatency: durationpb.New(3 * time.Millisecond), Simulated: true, Payload: []byte{0, 1, byte(i)}, PayloadSize: 3,
		}
		if i > 0 {
			traces[i].Mid = idgen.NewString()
		}
		want[i] = fmt.Sprintf("%s:true:0001%02x", idgen.Compact(uuid.MustParse(traces[i].Mid)), i)
	}
	// 无效的一条只丢弃自身，同组其余追踪照常写入并确认。
	invalid := proto.CloneOf(traces[0])
	invalid.TenantId = idgen.NewString()
	r.sendTrace(t, sim.ID, mq.CETypeMessageTraced, &eventv1.MessageTraceBatch{Traces: append(traces, invalid)})
	q := r.query(schema.TraceDatabase, schema.Messages, tdx.Col("mid"), tdx.Col("simulated"), tdx.Col("payload"))
	results, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (string, error) {
		var mid string
		var simulated bool
		var data []byte
		err := row.Scan(&mid, &simulated, &data)
		return fmt.Sprintf("%s:%t:%x", mid, simulated, data), err
	})
	require.NoError(t, err)
	require.ElementsMatch(t, want, results)
	id := idgen.New()
	conn := &eventv1.ConnectionTrace{
		Id: id.String(), Kind: eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_CONNECTED, Node: "n1", Count: 1,
		TenantId: r.tenant.String(), ProductId: r.product.String(), DeviceId: r.device.String(),
		OccurTime: timestamppb.New(at), Protocol: eventv1.Protocol_PROTOCOL_MQTT, Epoch: 1,
	}
	r.sendTrace(t, id, mq.CETypeConnectionTraced, conn)
	assert.Equal(t, 1, r.rows(t, schema.TraceDatabase, schema.Connections))
}

func (r *writerRig) sendTrace(t *testing.T, mid uuid.UUID, ce string, payload proto.Message) {
	t.Helper()
	msg := mq.Event{ID: mid, Subject: mq.TraceSubject(0), Type: ce, Tenant: r.tenant, Payload: payload}
	r.acked(t, r.send(t, msg), service.WriterTrace)
	msg.MsgID = idgen.NewString()
	r.acked(t, r.send(t, msg), service.WriterTrace)
}

func (r *writerRig) commandEvent(mid uuid.UUID, at time.Time, version int64) mq.Event {
	ev := r.event(time.Now())
	ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND
	ev.Payload = &eventv1.DeviceEvent_Command{Command: &eventv1.CommandRecord{
		CommandMid: mid.String(), Revision: version, Type: eventv1.CommandType_COMMAND_TYPE_PROPERTY_SET,
		Mode: eventv1.CommandMode_COMMAND_MODE_SYNC, State: eventv1.CommandState_COMMAND_STATE_SENT,
		Method: "thing.property.set", Qos: 1, CreatedBy: "system:command", CreateTime: timestamppb.New(at),
	}}
	return r.deviceEvent(mq.EventTypeCmd, mq.CETypeCommandStateChanged, ev)
}

func (r *writerRig) sendCommand(t *testing.T, mid uuid.UUID, at time.Time, version int64) mq.PubAck {
	t.Helper()
	return r.send(t, r.commandEvent(mid, at, version))
}

func (r *writerRig) command(t *testing.T, mid uuid.UUID, at time.Time, version, want int64) {
	t.Helper()
	r.acked(t, r.sendCommand(t, mid, at, version), service.WriterCommand)
	reads := &tdengine.Reads{Client: r.admin}
	revs, err := reads.Revisions(t.Context(), cmdlog.Query{
		Database: "iot_d30", TenantID: r.tenant, Devices: []uuid.UUID{r.device}, MIDs: []uuid.UUID{mid},
		Start: at, End: at.Add(time.Millisecond),
	})
	require.NoError(t, err)
	require.Equal(t, want, revs[mid])
	require.Equal(t, 1, r.rows(t, "iot_d30", schema.Commands))
}
