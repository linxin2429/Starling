package service

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func reportFixture(t testing.TB) (Decoder, *eventv1.DeviceEvent, *mq.Message) {
	t.Helper()
	v, err := protovalidate.New()
	require.NoError(t, err)
	cfg := Decoder{Partitions: 8, Validator: v}
	mid, tenant, product, device := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	ev := &eventv1.DeviceEvent{
		Mid: mid.String(), TenantId: tenant.String(), ProductId: product.String(), DeviceId: device.String(),
		EventTime: timestamppb.Now(), ReceiveTime: timestamppb.Now(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			ThingModelVersion: 2,
			Points: []*eventv1.PropertyPoint{{
				PropertyId: "Temp", SampleTime: timestamppb.Now(),
				Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 5.5}},
			}},
		}},
	}
	msg := &mq.Message{
		Subject: mq.EventSubject(mq.Partition(device, cfg.Partitions), mq.EventTypeProp, tenant, product),
		Header:  map[string][]string{mq.HeaderID: {ev.Mid}, mq.HeaderTenant: {ev.TenantId}, mq.HeaderType: {mq.CETypePropertyReported}},
	}
	msg.Data, err = proto.Marshal(ev)
	require.NoError(t, err)
	return cfg, ev, msg
}

func TestDecodeProperty(t *testing.T) {
	t.Parallel()
	d, ev, msg := reportFixture(t)
	for _, durable := range []string{WriterTD, WriterLatest} {
		m, err := d.Decode(msg, durable)
		require.NoError(t, err)
		require.Len(t, m.Points, 1)
		assert.Equal(t, ev.GetMid(), m.Mid.String())
		assert.Equal(t, int64(2), m.Version)
		assert.Equal(t, 5.5, m.Points[0].Value)
	}
	for _, durable := range []string{WriterCommand, WriterTrace} {
		_, err := d.Decode(msg, durable)
		require.ErrorIs(t, err, errEnvelope)
	}
	for _, change := range []func(*eventv1.DeviceEvent, *mq.Message){
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.ProductId = idgen.NewString() },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.TenantId = idgen.NewString() },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.Mid = idgen.NewString() },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.DeviceId = "invalid" },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.EventTime = nil },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) {
			ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY
		},
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.Payload = nil },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.GetProperty().ThingModelVersion = -1 },
		func(ev *eventv1.DeviceEvent, _ *mq.Message) { ev.GetProperty().Points[0].Value = nil },
		func(_ *eventv1.DeviceEvent, msg *mq.Message) { msg.Subject += ".other" },
		func(_ *eventv1.DeviceEvent, msg *mq.Message) {
			msg.Header[mq.HeaderType] = []string{mq.CETypeStatusChanged}
		},
	} {
		cfg, e, in := reportFixture(t)
		change(e, in)
		raw, err := proto.Marshal(e)
		require.NoError(t, err)
		in.Data = raw
		_, err = cfg.Decode(in, WriterTD)
		require.Error(t, err)
	}
}

func TestSampleValues(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		v    *eventv1.PropertyValue
		want any
	}{
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: -5}}, int64(-5)},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_BoolValue{BoolValue: true}}, true},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_StringValue{StringValue: "s"}}, "s"},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: "[]"}}, ingest.JSON("[]")},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: "null"}}, nil},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: "{"}}, nil},
		{&eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: math.NaN()}}, nil},
	} {
		p := &eventv1.PropertyPoint{PropertyId: "x", Value: tc.v, SampleTime: timestamppb.Now()}
		value, err := point(p)
		if tc.want == nil {
			require.ErrorIs(t, err, ingest.ErrInvalid)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, tc.want, value.Value)
		p.PropertyId = "@backfilled"
		_, err = point(p)
		require.ErrorIs(t, err, ingest.ErrInvalid)
	}
}

func TestEncodeDropped(t *testing.T) {
	t.Parallel()
	empty, err := encodeDropped(nil)
	require.NoError(t, err)
	assert.Nil(t, empty)
	raw, err := encodeDropped([]string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, `["a","b"]`, raw)
	_, err = encodeDropped([]string{"\xff"})
	require.Error(t, err)
	items := make([]string, 500)
	for i := range items {
		items[i] = strings.Repeat("温", 30) + "a"
	}
	raw, err = encodeDropped(items)
	require.NoError(t, err)
	str, ok := raw.(string)
	require.True(t, ok)
	assert.LessOrEqual(t, len(str), 16000)
	var truncatedItems truncated
	require.NoError(t, json.Unmarshal([]byte(str), &truncatedItems))
	assert.True(t, truncatedItems.Truncated)
	assert.Equal(t, len(items), truncatedItems.Count)
	n := len(truncatedItems.Items)
	require.Less(t, n, len(items))
	require.Positive(t, n)
	assert.Equal(t, items[:n], truncatedItems.Items)
	truncatedItems.Items = items[:n+1]
	larger, err := json.Marshal(truncatedItems)
	require.NoError(t, err)
	assert.Greater(t, len(larger), 16000)
}

func TestDecodeCommand(t *testing.T) {
	t.Parallel()
	received, created := time.Unix(1000, 0), time.Unix(998, 0)
	m := ingest.Message{At: received, Mid: idgen.New()}
	require.ErrorIs(t, command(&m, nil), ingest.ErrInvalid)
	id := idgen.New()
	c := &eventv1.CommandRecord{
		CommandMid: id.String(), CreateTime: timestamppb.New(created), Revision: 3,
		SentTime: timestamppb.New(created.Add(1800 * time.Microsecond)),
	}
	require.NoError(t, command(&m, c))
	assert.Equal(t, idgen.Derive(id, 3), m.Mid)
	assert.Equal(t, idgen.Compact(id), m.Values["command_mid"])
	assert.True(t, m.At.Equal(created))
	assert.Equal(t, received, m.Values["update_time"])
	assert.Nil(t, m.Values["finish_time"])
	assert.Equal(t, created.UTC().Add(time.Millisecond), m.Values["sent_time"])
	assert.Equal(t, c.GetRevision(), m.Values["revision"])
	first := m.Mid
	require.NoError(t, command(&m, c))
	assert.Equal(t, first, m.Mid, "重投必须写同一行")
	c.Revision++
	require.NoError(t, command(&m, c))
	assert.NotEqual(t, first, m.Mid, "不同修订不能互相覆盖")
	for _, revision := range []int64{0, math.MaxUint32 + 1} {
		c.Revision = revision
		require.ErrorIs(t, command(&m, c), ingest.ErrInvalid)
	}
}

func TestDeliveryResult(t *testing.T) {
	t.Parallel()
	err := errors.New("依赖不可用")
	assert.True(t, mq.IsPermanent(deliveryResult(ingest.Result{Outcome: ingest.Invalid, Err: err})))
	assert.Equal(t, mq.Hold(err), deliveryResult(ingest.Result{Outcome: ingest.Held, Err: err}))
	require.ErrorIs(t, deliveryResult(ingest.Result{Outcome: ingest.Retry, Err: err}), err)
	require.ErrorIs(t, deliveryResult(ingest.Result{Outcome: ingest.Expired}), mq.ErrSkip)
	require.ErrorIs(t, deliveryResult(ingest.Result{Outcome: ingest.Skipped}), mq.ErrSkip)
	require.NoError(t, deliveryResult(ingest.Result{Outcome: ingest.Written}))
	require.Error(t, deliveryResult(ingest.Result{Outcome: 99}))
}

type recordedMetrics struct {
	batches  int
	outcomes []string
}

func (m *recordedMetrics) Batch(context.Context, string, time.Duration) { m.batches++ }

func (m *recordedMetrics) Message(_ context.Context, _, result string, _ time.Duration) {
	m.outcomes = append(m.outcomes, result)
}

// latestStore 让指定设备的写入失败，其余设备视为已回填。
type latestStore struct {
	latest.Store
	failures map[uuid.UUID]error
	applied  []latest.Report
}

func (s *latestStore) Apply(_ context.Context, reports []latest.Report) []latest.Merged {
	s.applied = append(s.applied, reports...)
	merged := make([]latest.Merged, len(reports))
	for i := range reports {
		r := &reports[i]
		merged[i] = latest.Merged{Complete: true, Err: s.failures[r.DeviceID]}
	}
	return merged
}

func TestApplyLatestBatch(t *testing.T) {
	t.Parallel()
	offline := errors.New("单键失败")
	for _, tc := range []struct {
		name   string
		cause  error
		last   string
		assert func(*testing.T, error)
	}{
		{"单键失败退避", offline, "retry", func(t *testing.T, err error) {
			t.Helper()
			require.ErrorIs(t, err, offline)
			assert.False(t, mq.IsPermanent(err))
		}},
		{"取值无效进入死信", ingest.ErrInvalid, "invalid", func(t *testing.T, err error) {
			t.Helper()
			assert.True(t, mq.IsPermanent(err))
		}},
		{"熔断打开时留在本地", latest.ErrUnavailable, "held", func(t *testing.T, err error) {
			t.Helper()
			assert.IsType(t, mq.Hold(offline), err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ds := make([]*mq.Delivery, 4)
			var decoder Decoder
			for i := range ds {
				d, ev, msg := reportFixture(t)
				decoder = d
				switch i {
				case 0:
					msg.Data = []byte("无法解码")
				case 1:
					ev.Simulated = true
					raw, err := proto.Marshal(ev)
					require.NoError(t, err)
					msg.Data = raw
				}
				ds[i] = &mq.Delivery{Message: *msg}
			}
			failed, err := decoder.Decode(&ds[3].Message, WriterLatest)
			require.NoError(t, err)
			breaker := circuit.New(circuit.Options{Clock: clock.Real(), Failures: 1})
			store := &latestStore{failures: map[uuid.UUID]error{failed.DeviceID: tc.cause}}
			metrics := new(recordedMetrics)
			c := Consumers{
				Decoder: decoder, Clock: clock.Real(), Metrics: metrics, Valkey: breaker,
				Latest: latest.New(latest.Config{}, latest.Dependencies{Store: store, Valkey: breaker}),
			}
			errs := c.Apply(t.Context(), ds)
			require.Len(t, errs, len(ds))
			assert.True(t, mq.IsPermanent(errs[0]))
			require.ErrorIs(t, errs[1], mq.ErrSkip)
			require.NoError(t, errs[2])
			tc.assert(t, errs[3])
			assert.Len(t, store.applied, 2)
			assert.Equal(t, 1, metrics.batches)
			assert.Equal(t, []string{"invalid", "skipped", "written", tc.last}, metrics.outcomes)
		})
	}
}

func TestLatestIsolatesBothConflictingPayloads(t *testing.T) {
	t.Parallel()
	for _, conflict := range []bool{false, true} {
		decoder, ev, msg := qualifiedFixture(t)
		replay := &mq.Delivery{Message: *msg}
		replay.Header = maps.Clone(msg.Header)
		replay.Header.Set(mq.HeaderReplay, "1")
		replay.Header.Set(mq.HeaderMsgID, msg.ID()+"-r1")
		ev.GetProperty().Points = append(ev.GetProperty().Points, &eventv1.PropertyPoint{
			PropertyId: "Humidity", SampleTime: ev.GetReceiveTime(), RuleEligible: new(true),
			Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 60}},
		})
		if conflict {
			var err error
			replay.Data, err = proto.Marshal(ev)
			require.NoError(t, err)
		}
		ev.Mid = idgen.NewString()
		good := &mq.Delivery{Message: *msg}
		good.Header = maps.Clone(msg.Header)
		good.Header.Set(mq.HeaderID, ev.GetMid())
		good.Header.Set(mq.HeaderMsgID, ev.GetMid())
		body, err := proto.Marshal(ev)
		require.NoError(t, err)
		good.Data = body
		breaker := circuit.New(circuit.Options{Clock: clock.Real(), Failures: 1})
		store := &latestStore{}
		c := Consumers{
			Decoder: decoder, Clock: clock.Real(), Metrics: &recordedMetrics{}, Valkey: breaker,
			Latest: latest.New(latest.Config{}, latest.Dependencies{Store: store, Valkey: breaker}),
		}
		got := c.Apply(t.Context(), []*mq.Delivery{{Message: *msg}, good, replay})
		require.NoError(t, got[1])
		if !conflict {
			require.NoError(t, got[0])
			require.NoError(t, got[2])
			require.Len(t, store.applied, 3)
			continue
		}
		require.True(t, mq.IsPermanent(got[0]))
		require.True(t, mq.IsPermanent(got[2]))
		require.Len(t, store.applied, 1)
		require.Equal(t, good.ID(), store.applied[0].MID.String())
	}
}

type routeStore struct{ writes int }

func (s *routeStore) List(context.Context) ([]route.Storage, error)     { return nil, nil }
func (s *routeStore) ListStates(context.Context) ([]route.State, error) { return nil, nil }
func (s *routeStore) Apply(_ context.Context, state route.State, catalog route.Catalog, now time.Time, delay time.Duration) (route.Storage, error) {
	s.writes++
	storage, _ := route.Storage{}.Next(state, catalog, now, delay)
	return storage, nil
}

func domainMessage(t testing.TB, subject string, tid uuid.UUID, payload proto.Message) *mq.Delivery {
	t.Helper()
	body, err := anypb.New(payload)
	require.NoError(t, err)
	e := &eventv1.DomainEvent{
		Id: idgen.NewString(), TenantId: tid.String(), AggregateId: tid.String(), AggregateType: "tenant",
		AggregateVersion: 1, Payload: body,
	}
	raw, err := proto.Marshal(e)
	require.NoError(t, err)
	ceType := "iot." + strings.TrimPrefix(subject, "dom.") + ".v1"
	return &mq.Delivery{Message: mq.Message{Subject: subject, Data: raw, Header: map[string][]string{
		mq.HeaderID: {e.Id}, mq.HeaderTenant: {e.TenantId}, mq.HeaderType: {ceType},
	}}}
}

func TestTenantDomain(t *testing.T) {
	t.Parallel()
	store := new(routeStore)
	catalog := route.Catalog{"d30": {Name: "iot_d30", KeepDays: 30}}
	now, tid := time.Unix(1000, 0), idgen.New()
	h := Domains{Routes: route.NewCache(store, route.Options{Source: store, Catalog: catalog, Clock: clock.NewFake(now)})}
	created := &iamv1.TenantCreatedPayload{StorageTier: iamv1.StorageTier_STORAGE_TIER_D30}
	d := domainMessage(t, "dom.iam.tenant.created", tid, created)
	require.NoError(t, h.Tenant(t.Context(), d))
	require.NoError(t, h.Tenant(t.Context(), d))
	assert.Equal(t, 1, store.writes)
	db, err := h.Routes.Select(t.Context(), tid, now)
	require.NoError(t, err)
	assert.Equal(t, catalog["d30"], db)
	updated := domainMessage(t, "dom.iam.tenant.updated", tid, new(iamv1.TenantUpdatedPayload))
	require.NoError(t, h.Tenant(t.Context(), updated))
	assert.Equal(t, 1, store.writes)
	d.Header[mq.HeaderTenant] = []string{idgen.NewString()}
	updated.Header[mq.HeaderID] = []string{idgen.NewString()}
	for _, bad := range []*mq.Delivery{d, updated, {}, domainMessage(t, "dom.iam.tenant.created", tid, new(iamv1.TenantCreatedPayload))} {
		assert.True(t, mq.IsPermanent(h.Tenant(t.Context(), bad)))
		assert.True(t, mq.IsPermanent(h.Published(t.Context(), bad)))
	}
}

func FuzzIngestDecode(f *testing.F) {
	d, ev, msg := reportFixture(f)
	f.Add(msg.Data)
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, raw []byte) {
		m := *msg
		m.Data = raw
		got, err := d.Decode(&m, WriterTD)
		if err == nil {
			assert.Equal(t, ev.GetMid(), got.Mid.String())
			assert.Equal(t, ev.GetTenantId(), got.TenantID.String())
			assert.Equal(t, ev.GetProductId(), got.ProductID.String())
			assert.True(t, got.Simulated || len(got.Points) > 0)
		}
	})
}

func FuzzDroppedEncoding(f *testing.F) {
	f.Add("温度\x00\\", uint16(500))
	f.Add("\xff", uint16(5))
	f.Add(strings.Repeat("foo", 30), uint16(255))
	f.Fuzz(func(t *testing.T, s string, n uint16) {
		if len(s) > 1024 || n > 1024 {
			return
		}
		items := make([]string, n)
		for i := range items {
			items[i] = s
		}
		got, err := encodeDropped(items)
		if n == 0 {
			require.NoError(t, err)
			require.Nil(t, got)
			return
		}
		if !utf8.ValidString(s) {
			require.Error(t, err)
			return
		}
		require.NoError(t, err)
		text, ok := got.(string)
		require.True(t, ok)
		require.LessOrEqual(t, len(text), 16000)
		if text[0] == '[' {
			var decoded []string
			require.NoError(t, json.Unmarshal([]byte(text), &decoded))
			assert.Equal(t, items, decoded)
			return
		}
		var decoded truncated
		require.NoError(t, json.Unmarshal([]byte(text), &decoded))
		require.True(t, decoded.Truncated)
		require.Equal(t, len(items), decoded.Count)
		require.Less(t, len(decoded.Items), len(items))
		assert.Equal(t, items[:len(decoded.Items)], decoded.Items)
	})
}

func traceDelivery(t *testing.T, tenant uuid.UUID, traces ...*eventv1.MessageTrace) *mq.Delivery {
	t.Helper()
	raw, err := proto.Marshal(&eventv1.MessageTraceBatch{Traces: traces})
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{Subject: mq.TraceSubject(0), Data: raw, Header: map[string][]string{
		mq.HeaderID: {idgen.NewString()}, mq.HeaderTenant: {tenant.String()}, mq.HeaderType: {mq.CETypeMessageTraced},
	}}}
}

func sampleTrace(tenant, device uuid.UUID) *eventv1.MessageTrace {
	return &eventv1.MessageTrace{
		Mid: idgen.NewString(), TenantId: tenant.String(), ProductId: idgen.NewString(), DeviceId: device.String(),
		ReceiveTime: timestamppb.New(time.UnixMilli(1000).UTC()), Topic: "/test", Code: 200, Node: "n1",
		Protocol: eventv1.Protocol_PROTOCOL_MQTT, ProcessLatency: durationpb.New(time.Millisecond),
	}
}

func TestTraceBatchExpands(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	d := Decoder{Partitions: 2, Validator: v}
	tenant, device, moved := idgen.New(), idgen.New(), idgen.New()
	for mq.Partition(device, 2) != 0 {
		device = idgen.New()
	}
	for mq.Partition(moved, 2) != 1 {
		moved = idgen.New()
	}
	good, last := sampleTrace(tenant, device), sampleTrace(tenant, device)
	gateway := idgen.New()
	good.GatewayId = gateway.String()
	bad := sampleTrace(tenant, device)
	bad.Mid = "不是标识"
	msg := traceDelivery(t, tenant, good, bad, sampleTrace(idgen.New(), device), sampleTrace(tenant, moved), last)
	got := d.Append(make([]ingest.Message, 1), &msg.Message, WriterTrace)
	require.Len(t, got, 6)
	require.Equal(t, idgen.Compact(gateway), got[1].Values["gateway_id"])
	require.Nil(t, got[5].Values["gateway_id"])
	for i, want := range []struct {
		mid string
		err error
	}{{good.Mid, nil}, {"", ingest.ErrInvalid}, {"", errEnvelope}, {"", errEnvelope}, {last.Mid, nil}} {
		m := got[i+1]
		require.ErrorIs(t, m.Invalid, want.err)
		if want.err == nil {
			assert.Equal(t, want.mid, m.Mid.String())
			assert.Equal(t, schema.Messages, m.Stable)
			assert.Equal(t, int64(1), m.Values["process_latency_ms"])
		}
	}
	for name, change := range map[string]func(*mq.Message){
		"没有记录": func(m *mq.Message) { m.Data = nil },
		"无法解码": func(m *mq.Message) { m.Data = []byte("x") },
		"类型不符": func(m *mq.Message) { m.Header[mq.HeaderType] = []string{"iot.device.message.traced.v1"} },
	} {
		msg = traceDelivery(t, tenant, good)
		change(&msg.Message)
		got = d.Append(nil, &msg.Message, WriterTrace)
		require.Len(t, got, 1, name)
		require.Error(t, got[0].Invalid, name)
	}
}

func TestSettleMergesRecords(t *testing.T) {
	t.Parallel()
	cause := errors.New("写入失败")
	for _, tc := range []struct {
		name     string
		outcomes []ingest.Outcome
		check    func(error) bool
	}{
		{"全部写入", []ingest.Outcome{ingest.Written, ingest.Written}, func(err error) bool { return err == nil }},
		{"一条无效仍确认", []ingest.Outcome{ingest.Invalid, ingest.Written}, func(err error) bool { return err == nil }},
		{"过期与无效按跳过", []ingest.Outcome{ingest.Expired, ingest.Invalid}, func(err error) bool { return errors.Is(err, mq.ErrSkip) }},
		{"一条重试整条重投", []ingest.Outcome{ingest.Written, ingest.Retry, ingest.Invalid}, func(err error) bool {
			return errors.Is(err, cause) && !mq.IsPermanent(err)
		}},
		{"一条暂停整条保留", []ingest.Outcome{ingest.Retry, ingest.Held, ingest.Written}, func(err error) bool {
			return assert.ObjectsAreEqual(mq.Hold(cause), err)
		}},
		{"全部无效", []ingest.Outcome{ingest.Invalid, ingest.Invalid}, mq.IsPermanent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			metrics := new(recordedMetrics)
			c := Consumers{Clock: clock.Real(), Metrics: metrics}
			// 另一条投递夹在前面，确认各自归并。
			results := append(make([]ingest.Result, 0, len(tc.outcomes)+1), ingest.Result{Outcome: ingest.Written})
			owner := append(make([]int, 0, len(tc.outcomes)+1), 0)
			for _, o := range tc.outcomes {
				results = append(results, ingest.Result{Outcome: o, Err: cause})
				owner = append(owner, 1)
			}
			errs := c.settle(t.Context(), WriterTrace, []*mq.Delivery{{}, {}}, owner, results, time.Now())
			require.Len(t, errs, 2)
			require.NoError(t, errs[0])
			assert.True(t, tc.check(errs[1]), "%v", errs[1])
			assert.Len(t, metrics.outcomes, len(results))
		})
	}
}
