//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// moveTier 模拟 IAM 已对账的下一版档位，把生效时刻设在十分钟前，便于测试错过 PG 刷新的副本。
func (r *writerRig) moveTier(t *testing.T, now time.Time) {
	t.Helper()
	recorder, err := audit.NewRecorder("data", outbox.NewWriter(outbox.WriterOptions{Service: "data"}))
	require.NoError(t, err)
	catalog := route.Catalog{"d30": {Name: "iot_d30", KeepDays: 30}, "d90": {Name: "iot_d90", KeepDays: 90}}
	store := pg.Routes{DB: r.pg.App, Audit: recorder}
	s, err := store.Apply(t.Context(), route.State{TenantID: r.tenant, Tier: "d90", Version: 2}, catalog, now.Add(-12*time.Minute), 2*time.Minute)
	require.NoError(t, err)
	require.Len(t, s.Periods, 2)
	require.Equal(t, now.Add(-10*time.Minute), *s.Periods[1].StartTime)
}

func (r *writerRig) staleEvent(t *testing.T, at time.Time) string {
	t.Helper()
	ev := r.event(at)
	ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
	ev.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "low", Level: "info", ParamsJson: "{}"}}
	msg := r.deviceEvent(mq.EventTypeEvent, mq.CETypeEventReported, ev)
	r.acked(t, r.send(t, msg), service.WriterTD)
	r.sendTrace(t, msg.ID, mq.CETypeMessageTraced, &eventv1.MessageTraceBatch{Traces: []*eventv1.MessageTrace{{
		Mid: ev.GetMid(), TenantId: ev.GetTenantId(), ProductId: ev.GetProductId(), DeviceId: ev.GetDeviceId(),
		ReceiveTime: ev.GetReceiveTime(), Topic: "/low", Code: 200, Node: "n2", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		ProcessLatency: durationpb.New(2 * time.Millisecond), EventCount: 1,
	}}})
	return ev.GetMid()
}

func (r *writerRig) changedTier(t *testing.T, api *runningUnit) {
	t.Helper()
	cfg := r.cfg.Route
	r.cfg.Route.RefreshInterval, r.cfg.Route.ReconcileInterval = time.Hour, time.Hour
	r.cfg.Route.ActivationDelay = 3 * time.Hour
	old := r.run(t, "delayed-routing", conf.UnitWriter)
	r.cfg.Route = cfg
	r.ensureModel(t, 2)
	now := time.Now().UTC().Truncate(time.Millisecond)
	r.moveTier(t, now)
	a := r.send(t, r.property(now, rpm(151)))
	r.acked(t, a, service.WriterTD, service.WriterLatest)
	mid := r.staleEvent(t, now)
	require.Equal(t, 5, r.rows(t, "iot_d30", r.stable()))
	old.stop()
	current := r.run(t, "current-routing", conf.UnitWriter)
	r.ensureModel(t, 2)
	// 旧库有采样时间较晚的列，新库收到较早的补报。清缓存后两者都应由回填恢复。
	require.NoError(t, r.kv.FlushDB(t.Context()).Err())
	b := r.send(t, r.property(now.Add(-20*time.Minute), rpm(150)))
	r.acked(t, b, service.WriterTD, service.WriterLatest)
	r.latest(t, 151, true)
	s, err := r.live.Get(t.Context(), r.tenant, r.device, nil)
	require.NoError(t, err)
	require.Equal(t, "telemetry-ready", s.Values["text"].Value.GetStringValue())
	require.Equal(t, 1, r.rows(t, "iot_d90", r.stable()))
	r.crossTierRead(t, api, mid, now)
	// 缓存丢失后，原始采样时间超前四分钟的点也能被历史查询找回。
	c := r.send(t, r.property(now.Add(4*time.Minute), rpm(280)))
	r.acked(t, c, service.WriterTD, service.WriterLatest)
	require.NoError(t, r.kv.FlushDB(t.Context()).Err())
	d := r.send(t, r.property(now.Add(time.Second), textPoint("fill-future")))
	r.acked(t, d, service.WriterTD, service.WriterLatest)
	r.latest(t, 280, true)
	r.mixedLatest(t)
	current.stop()
}

func (r *writerRig) crossTierRead(t *testing.T, api *runningUnit, mid string, now time.Time) {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+api.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { assert.NoError(t, conn.Close()) }()
	ctx := r.caller(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: r.tenant.String(),
		DataScope: principal.ScopeAll, PlatformAdmin: true,
	})
	device := "devices/" + r.device.String()
	resp, err := datav1.NewPropertyServiceClient(conn).ListPropertyRecords(ctx, &datav1.ListPropertyRecordsRequest{
		Parent: device, PropertyIds: []string{"rpm"}, StartTime: timestamppb.New(now.Add(-time.Hour)), EndTime: timestamppb.Now(),
	})
	require.NoError(t, err)
	points := map[int64]int64{}
	for _, p := range resp.GetPropertyRecords() {
		points[p.GetTs()] = p.GetValues()["rpm"].GetIntValue()
	}
	assert.Equal(t, int64(151), points[now.UnixMilli()])
	assert.Equal(t, int64(150), points[now.Add(-20*time.Minute).UnixMilli()])
	series, err := datav1.NewPropertyServiceClient(conn).AggregatePropertyRecords(ctx, &datav1.AggregatePropertyRecordsRequest{
		Parent: "products/" + r.product.String(), Devices: []string{device}, PropertyPaths: []string{"rpm"},
		Functions: []datav1.AggregateFunction{datav1.AggregateFunction_AGGREGATE_FUNCTION_MAX},
		StartTime: timestamppb.New(now.Add(-time.Hour)), EndTime: timestamppb.Now(), Interval: durationpb.New(time.Minute),
	})
	require.NoError(t, err)
	require.Len(t, series.GetSeries(), 1)
	maxima := make([]int64, 0, len(series.GetSeries()[0].GetWindows()))
	for _, window := range series.GetSeries()[0].GetWindows() {
		maxima = append(maxima, window.GetValue().GetIntValue())
	}
	require.Contains(t, maxima, int64(151))
	require.Contains(t, maxima, int64(150))
	trace, err := datav1.NewMessageTraceServiceClient(conn).GetMessageTrace(ctx, &datav1.GetMessageTraceRequest{Name: "messageTraces/" + mid})
	require.NoError(t, err)
	assert.Equal(t, device, trace.GetDevice())
	require.Len(t, trace.GetMessageLogs(), 1)
	require.Len(t, trace.GetEventLogs(), 1)
	assert.Equal(t, "low", trace.GetEventLogs()[0].GetEventId())
}
