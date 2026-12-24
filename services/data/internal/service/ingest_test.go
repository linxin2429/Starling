package service

import (
	"context"
	"encoding/json/v2"
	"errors"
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
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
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
	assert.Equal(t, id, m.Mid)
	assert.True(t, m.At.Equal(created))
	assert.Equal(t, received, m.Values["update_time"])
	assert.Nil(t, m.Values["finish_time"])
	assert.Equal(t, created.UTC().Add(time.Millisecond), m.Values["sent_time"])
	assert.Equal(t, c.GetRevision(), m.Revision)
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
