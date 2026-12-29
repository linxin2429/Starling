package service

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type queryStorage struct {
	s                                         *QueryService
	visible                                   query.Targets
	device, other, product, mid, conn, tenant uuid.UUID
	ts                                        time.Time
	result                                    string
	liveErr, tdErr                            error
}

func (f *queryStorage) Lookup(ctx context.Context, a query.Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	if f.visible != nil {
		return f.visible.Lookup(ctx, a, ids)
	}
	if a.TenantID != f.tenant {
		return nil, nil
	}
	return map[uuid.UUID]uuid.UUID{f.device: f.product, f.other: f.product}, nil
}

func (*queryStorage) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return schema.Directory{"Temp": {ID: "Temp", Columns: []schema.Field{{Name: "c_temp", Type: tsl.TypeDouble}}}}, nil
}

func (*queryStorage) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "old", KeepDays: 30}}, nil
}

func (f *queryStorage) Get(context.Context, uuid.UUID, []uuid.UUID, []string) (map[uuid.UUID]query.Snapshot, error) {
	return map[uuid.UUID]query.Snapshot{f.device: {Complete: true, Values: query.Samples{
		"label": {TS: 1, Value: "hi"}, "Temp": {TS: 2, Value: 1.5}, "flag": {TS: 3, Value: false}, "obj": {TS: 4, Value: query.JSON(`{}`)},
	}}}, f.liveErr
}

func (f *queryStorage) Latest(context.Context, query.Origin, schema.Directory, time.Time, query.Pending) (query.Samples, error) {
	return query.Samples{"Temp": {TS: 5, Value: 2.5}}, f.tdErr
}

func (f *queryStorage) Properties(_ context.Context, r query.PropertyRead, _ query.Pending) ([]query.Record, error) {
	start := r.Start.UnixMilli()
	vals := []query.Record{{TS: start, Values: map[string]any{"Temp": 3.0}}, {TS: start + 1, Values: map[string]any{"Temp": 4.0}}}
	if !r.After.TS.IsZero() {
		vals = vals[1:]
	}
	return vals, f.tdErr
}

func (f *queryStorage) Aggregate(_ context.Context, r query.AggregateRead, _ query.Pending) ([]query.Bucket, error) {
	return []query.Bucket{{DeviceID: r.DeviceIDs[0], Count: 4, Sum: 22, TS: r.Start.UnixMilli()}}, f.tdErr
}

func (f *queryStorage) Logs(_ context.Context, r query.LogRead, _ query.Pending) ([]query.Entry, error) {
	e := query.Entry{DeviceID: f.device, Kind: r.Kind, Cursor: query.Cursor{MID: f.mid, TS: f.ts}}
	switch r.Kind {
	case query.EventLog:
		e.Event = &query.Event{ID: "alert", Level: "alert", ReceiveTime: f.ts, Backfill: true, Params: `{}`}
	case query.DeviceLog:
		e.Log = &query.DeviceRecord{Level: "warn", Module: "motor", Code: "W1", Content: "热", ReceiveTime: f.ts}
		if r.Limit == 2 && r.After.TS.IsZero() {
			second := e
			second.MID = f.conn
			return []query.Entry{e, second}, nil
		}
	case query.JobLog:
		e.Job = &query.JobRecord{JobID: f.mid, ExecutionID: f.conn, Type: "message", State: "succeeded", Progress: new(int32(0))}
	case query.OTALog:
		e.OTA = &query.OTARecord{Kind: "upgrade_finished", State: "released", Module: "motor", Attempt: new(int32(3))}
	case query.MessageLog:
		e.Message = &query.Message{Payload: []byte("raw"), Method: "thing.service.set", MessageID: "123", Code: 404, EventCount: 1}
		e.Message.GatewayID = f.other
	case query.ConnectionLog:
		e.MID = f.conn
		e.Connection = &query.Connection{Kind: "publish_rejected", Node: "edge", RemoteAddr: "127.0.0.1"}
		e.Connection.GatewayID = f.other
	case query.StatusLog:
		e.MID = f.conn
		e.Status = &query.Status{State: "online", Epoch: 9}
	case query.CommandLog:
		if r.Method == "" {
			return nil, nil
		}
		e.Command = &query.Command{Type: "PROPERTY_SET", Mode: "ASYNC", State: "SUCCEEDED", Revision: 9, SendTime: f.ts, UpdateTime: f.ts}
	}
	if len(r.MIDs) > 0 && r.MIDs[0] != e.MID {
		return nil, nil
	}
	return []query.Entry{e}, f.tdErr
}

func newQueryRPC(t *testing.T) (*queryStorage, context.Context) {
	t.Helper()
	ts := time.Date(2026, 2, 1, 2, 3, 0, 0, time.UTC)
	f := &queryStorage{device: idgen.New(), other: idgen.New(), product: idgen.New(), mid: idgen.NewV7At(ts), conn: idgen.NewV7At(ts), tenant: idgen.New(), ts: ts}
	clk := clock.NewFake(ts.Add(time.Hour))
	v := query.NewVisibility(f, time.Second, clk)
	e := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 5}), nil)
	t.Cleanup(v.Close)
	t.Cleanup(e.Close)
	data := &query.Service{
		Visibility: v, Clock: clk, Routes: f, Catalog: f, Live: f, Store: f, Executor: e, MaxBytes: 2 << 20,
		TraceDB: route.Database{Name: "trace", KeepDays: 15},
	}
	s, err := NewQueryService(data, QueryOptions{
		Timeout: 4 * time.Second, Key: strings.Repeat("k", 32),
		Observe: func(_ context.Context, kind, result string, _ time.Duration) { f.result = kind + "-" + result },
	})
	require.NoError(t, err)
	f.s = s
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{TenantID: f.tenant.String(), Type: principal.TypeApp, DataScope: principal.ScopeAll})
	return f, ctx
}

func TestQueryLatest(t *testing.T) {
	f, ctx := newQueryRPC(t)
	r := &datav1.GetLatestPropertiesRequest{Name: "devices/" + f.device.String() + "/latestProperties"}
	got, err := f.s.GetLatestProperties(ctx, r)
	require.NoError(t, err)
	require.Equal(t, "latest-ok", f.result)
	require.Len(t, got.Samples, 4)
	require.Equal(t, "Temp", got.Samples[0].PropertyId)
	require.Equal(t, 1.5, got.Samples[0].Value.GetDoubleValue())
	require.IsType(t, &datav1.PropertyValue_BoolValue{}, got.Samples[1].Value.Value)
	require.Equal(t, "hi", got.Samples[2].Value.GetStringValue())
	require.Equal(t, "{}", got.Samples[3].Value.GetJsonValue())
	f.tdErr = biz.ErrTimeout
	other := "devices/" + f.other.String() + "/latestProperties"
	batch, err := f.s.BatchGetLatestProperties(ctx, &datav1.BatchGetLatestPropertiesRequest{Names: []string{other, r.Name}})
	require.NoError(t, err)
	require.True(t, batch.LatestProperties[0].Incomplete)
	require.False(t, batch.LatestProperties[1].Incomplete)
	require.Equal(t, "latest-incomplete", f.result)
	f.liveErr, f.tdErr = biz.ErrUnavailable, nil
	got, err = f.s.GetLatestProperties(ctx, r)
	require.NoError(t, err)
	require.Equal(t, 2.5, got.Samples[0].Value.GetDoubleValue())
	require.Equal(t, "latest-fallback", f.result)
	f.s.data.MaxBytes = 1
	got, err = f.s.GetLatestProperties(ctx, r)
	require.ErrorIs(t, err, biz.ErrResponseSizeExceeded)
	require.Nil(t, got)
	require.Equal(t, "latest-rejected", f.result)
	_, err = f.s.GetLatestProperties(t.Context(), r)
	require.True(t, errorx.IsCode(err, errorx.CodeUnauthenticated))
	r.Name = "devices/bad/latestProperties"
	_, err = f.s.GetLatestProperties(ctx, r)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
}

func TestQueryRecords(t *testing.T) {
	f, ctx := newQueryRPC(t)
	r := &datav1.ListPropertyRecordsRequest{
		Parent: "devices/" + f.device.String(), PropertyIds: []string{"Temp"},
		StartTime: timestamppb.New(f.ts), EndTime: timestamppb.New(f.ts.Add(time.Minute)), PageSize: 1,
		SortDirection: datav1.SortDirection_SORT_DIRECTION_ASCENDING,
	}
	page, err := f.s.ListPropertyRecords(ctx, r)
	require.NoError(t, err)
	require.NotEmpty(t, page.NextPageToken)
	require.Equal(t, 3.0, page.PropertyRecords[0].Values["Temp"].GetDoubleValue())
	r.PageToken = page.NextPageToken
	page, err = f.s.ListPropertyRecords(ctx, r)
	require.NoError(t, err)
	require.Empty(t, page.NextPageToken)
	require.Equal(t, 4.0, page.PropertyRecords[0].Values["Temp"].GetDoubleValue())
	r.PropertyIds = []string{"other"}
	_, err = f.s.ListPropertyRecords(ctx, r)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	ar := &datav1.AggregatePropertyRecordsRequest{
		Parent: "products/" + f.product.String(), Devices: []string{r.Parent},
		PropertyPaths: []string{"Temp"}, StartTime: r.StartTime, EndTime: r.EndTime, Interval: durationpb.New(30 * time.Second),
		Functions: []datav1.AggregateFunction{datav1.AggregateFunction_AGGREGATE_FUNCTION_AVG, datav1.AggregateFunction_AGGREGATE_FUNCTION_COUNT},
		Fill:      datav1.AggregatePropertyRecordsRequest_FILL_MODE_NULL,
	}
	series, err := f.s.AggregatePropertyRecords(ctx, ar)
	require.NoError(t, err)
	require.Len(t, series.Series, 2)
	require.Equal(t, 5.5, series.Series[0].Windows[0].Value.GetDoubleValue())
	require.Nil(t, series.Series[0].Windows[1].Value)
	require.EqualValues(t, 4, series.Series[1].Windows[0].Value.GetIntValue())
	require.EqualValues(t, 0, series.Series[1].Windows[1].Value.GetIntValue())
	f.tdErr = biz.ErrTimeout
	_, err = f.s.AggregatePropertyRecords(ctx, ar)
	require.ErrorIs(t, err, biz.ErrTimeout)
	require.Equal(t, "aggregate-timeout", f.result)
	ar.Devices = []string{"bad"}
	_, err = f.s.AggregatePropertyRecords(ctx, ar)
	require.Error(t, err)
	ar.Parent = "bad"
	_, err = f.s.AggregatePropertyRecords(ctx, ar)
	require.Error(t, err)
}

func TestQueryLogs(t *testing.T) {
	f, ctx := newQueryRPC(t)
	parent := "devices/" + f.device.String()
	start, end := timestamppb.New(f.ts), timestamppb.New(f.ts.Add(time.Minute))
	events, err := f.s.ListEventLogs(ctx, &datav1.ListEventLogsRequest{Parent: parent, StartTime: start, EndTime: end, Level: "alert"})
	require.NoError(t, err)
	require.True(t, events.EventLogs[0].Backfill)
	status, err := f.s.ListStatusLogs(ctx, &datav1.ListStatusLogsRequest{Parent: parent, StartTime: start, EndTime: end})
	require.NoError(t, err)
	require.Equal(t, datav1.StatusLog_STATE_ONLINE, status.StatusLogs[0].State)
	msgs, err := f.s.ListMessageLogs(ctx, &datav1.ListMessageLogsRequest{Parent: parent, StartTime: start, EndTime: end, FailedOnly: true})
	require.NoError(t, err)
	require.Equal(t, []byte("raw"), msgs.MessageLogs[0].Payload)
	require.Equal(t, "devices/"+f.other.String(), msgs.MessageLogs[0].Gateway)
	conns, err := f.s.ListConnectionLogs(ctx, &datav1.ListConnectionLogsRequest{Parent: parent, StartTime: start, EndTime: end})
	require.NoError(t, err)
	require.Equal(t, datav1.ConnectionLog_KIND_PUBLISH_REJECTED, conns.ConnectionLogs[0].Kind)
	require.Equal(t, "devices/"+f.other.String(), conns.ConnectionLogs[0].Gateway)
	get := func(mid uuid.UUID) (*datav1.MessageTrace, error) {
		return f.s.GetMessageTrace(ctx, &datav1.GetMessageTraceRequest{Name: "messageTraces/" + mid.String()})
	}
	msg, err := get(f.mid)
	require.NoError(t, err)
	require.Equal(t, datav1.CommandLog_TYPE_PROPERTY_SET, msg.CommandLog.Type)
	require.Equal(t, datav1.CommandLog_STATE_SUCCEEDED, msg.CommandLog.State)
	require.Nil(t, msg.CommandLog.DeliverTime)
	require.NotNil(t, msg.CommandLog.SendTime)
	require.Equal(t, events.EventLogs[0].Mid, msg.EventLogs[0].Mid)
	conn, err := get(f.conn)
	require.NoError(t, err)
	require.Equal(t, conns.ConnectionLogs[0].Mid, conn.ConnectionLog.Mid)
	require.EqualValues(t, 9, conn.StatusLog.Epoch)
	_, err = get(idgen.New())
	require.ErrorIs(t, err, biz.ErrMessageTraceNotFound)
	_, err = get(uuid.Nil)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	f.tdErr = biz.ErrTimeout
	_, err = f.s.ListStatusLogs(ctx, &datav1.ListStatusLogsRequest{Parent: parent, StartTime: start, EndTime: end})
	require.ErrorIs(t, err, biz.ErrTimeout)
	_, err = f.s.ListStatusLogs(ctx, &datav1.ListStatusLogsRequest{})
	require.Error(t, err)
}

func TestDeviceLogExactFilter(t *testing.T) {
	f, ctx := newQueryRPC(t)
	for _, tc := range []struct{ field, module, code string }{
		{"module", "a\x00b", "ab"},
		{"code", "ab", "a\x00b"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			rows, err := f.s.ListDeviceLogs(ctx, &datav1.ListDeviceLogsRequest{
				Parent: "devices/" + f.device.String(), Module: tc.module, Code: tc.code,
				StartTime: timestamppb.New(f.ts), EndTime: timestamppb.New(f.ts.Add(time.Minute)),
			})
			require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument), "不能把带 NUL 的条件改写为 ab")
			require.Nil(t, rows)
		})
	}
}

func TestArchiveRPC(t *testing.T) {
	f, ctx := newQueryRPC(t)
	parent := "devices/" + f.device.String()
	start, end := timestamppb.New(f.ts), timestamppb.New(f.ts.Add(time.Minute))
	req := &datav1.ListDeviceLogsRequest{
		Parent: parent, StartTime: start, EndTime: end, PageSize: 1, Level: "WARN", Module: "motor", Code: "W1",
	}
	logs, err := f.s.ListDeviceLogs(ctx, req)
	require.NoError(t, err)
	require.Len(t, logs.DeviceLogs, 1)
	require.Equal(t, "WARN", logs.DeviceLogs[0].Level)
	require.Equal(t, "热", logs.DeviceLogs[0].Content)
	require.NotEmpty(t, logs.NextPageToken)
	req.PageToken, req.Code = logs.NextPageToken, "W2"
	_, err = f.s.ListDeviceLogs(ctx, req)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	req.Code = "W1"
	_, err = f.s.ListDeviceLogs(ctx, req)
	require.NoError(t, err)
	job := &datav1.ListJobLogsRequest{Parent: parent, StartTime: start, EndTime: end, Job: "jobs/" + f.mid.String()}
	jobs, err := f.s.ListJobLogs(ctx, job)
	require.NoError(t, err)
	require.Len(t, jobs.JobLogs, 1)
	require.Equal(t, datav1.JobLog_TYPE_MESSAGE, jobs.JobLogs[0].Type)
	require.Equal(t, datav1.JobLog_STATE_SUCCEEDED, jobs.JobLogs[0].State)
	require.Equal(t, new(int32(0)), jobs.JobLogs[0].Progress)
	require.Equal(t, job.Job+"/executions/"+f.conn.String(), jobs.JobLogs[0].Execution)
	job.Job = parent
	_, err = f.s.ListJobLogs(ctx, job)
	require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
	ota := &datav1.ListOtaLogsRequest{Parent: parent, StartTime: start, EndTime: end, Module: "motor"}
	modules, err := f.s.ListOtaLogs(ctx, ota)
	require.NoError(t, err)
	require.Len(t, modules.OtaLogs, 1)
	require.Equal(t, datav1.OtaLog_KIND_UPGRADE_FINISHED, modules.OtaLogs[0].Kind)
	require.Equal(t, datav1.OtaLog_STATE_RELEASED, modules.OtaLogs[0].State)
	require.EqualValues(t, 3, modules.OtaLogs[0].Attempt)
	ota.Parent = "devices/" + idgen.NewString()
	_, err = f.s.ListOtaLogs(ctx, ota)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound)
}
