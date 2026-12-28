package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func TestExportSelectors(t *testing.T) {
	product, device := idgen.New(), idgen.New()
	now := time.Unix(1800000000, 0).UTC()
	paths := []string{"Temp"}
	q := &datav1.DataExportQuery{
		Product: "products/" + product.String(), Devices: []string{"devices/" + device.String()},
		StartTime: timestamppb.New(now.Add(-time.Hour)), EndTime: timestamppb.New(now),
	}
	task := &datav1.DataExportTask{Format: datav1.DataExportTask_FORMAT_XLSX, Query: q}
	parse := func(source string) export.Selection {
		t.Helper()
		got, err := exportInput(task)
		require.NoError(t, err)
		require.Equal(t, export.XLSX, got.Format)
		require.Equal(t, source, got.Source)
		require.Equal(t, product, got.ProductID)
		require.Equal(t, device, got.Devices[0])
		require.Equal(t, now, got.End)
		return got
	}
	q.Selector = &datav1.DataExportQuery_Raw{Raw: &datav1.RawExport{PropertyIds: paths}}
	require.Equal(t, paths, parse(export.Raw).Paths)
	q.Selector = &datav1.DataExportQuery_Aggregate{Aggregate: &datav1.AggregateExport{
		PropertyPaths: paths, Interval: durationpb.New(time.Second), TimeZone: "Asia/Shanghai",
		Functions: []datav1.AggregateFunction{datav1.AggregateFunction_AGGREGATE_FUNCTION_LAST},
	}}
	aggregate := parse(export.Aggregate)
	require.Equal(t, time.Second.Nanoseconds(), aggregate.IntervalNanos)
	require.Equal(t, []query.Function{query.Last}, aggregate.Functions)
	q.Selector = &datav1.DataExportQuery_State{State: &datav1.StateExport{
		MaxGap: durationpb.New(time.Hour), Source: &datav1.StateExport_Connectivity{Connectivity: true},
	}}
	require.True(t, parse(export.State).Connectivity)
	q.Selector = &datav1.DataExportQuery_Interpolation{Interpolation: &datav1.InterpolationExport{
		PropertyPaths: paths, MaxGap: durationpb.New(time.Minute), Step: durationpb.New(time.Second),
		Mode: datav1.InterpolationMode_INTERPOLATION_MODE_LINEAR,
	}}
	require.Equal(t, time.Minute.Nanoseconds(), parse(export.Interpolation).GapNanos)
	q.Selector = &datav1.DataExportQuery_Rollup{Rollup: &datav1.RollupExport{
		PropertyPaths: paths, Granularity: datav1.RollupGranularity_ROLLUP_GRANULARITY_HOUR,
	}}
	require.Equal(t, "hour", parse(export.Rollup).Granularity)
	q.Selector = &datav1.DataExportQuery_Event{Event: &datav1.EventExport{EventId: "open", Level: "alert"}}
	require.Equal(t, "open", parse(export.Event).EventID)
	q.Selector = &datav1.DataExportQuery_Status{Status: true}
	parse(export.Status)
	q.Selector = &datav1.DataExportQuery_Status{Status: false}
	_, err := exportInput(task)
	require.Error(t, err)
	q.Devices[0] = "bad"
	_, err = exportInput(task)
	require.Error(t, err)
	q.Product = "bad"
	_, err = exportInput(task)
	require.Error(t, err)
	_, err = exportInput(nil)
	require.Error(t, err)
}

func TestExportResources(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	s := ExportService{Tasks: &export.Service{Clock: clock.NewFake(now)}}
	v := export.Task{
		ID: idgen.New(), Created: now, State: "succeeded", Format: "csv", Result: &export.Result{Expires: now},
	}
	item, err := s.resource(v, nil)
	require.NoError(t, err)
	require.Nil(t, item.Query)
	require.True(t, item.Result.Expired)
	require.Equal(t, datav1.DataExportTask_FORMAT_CSV, item.Format)
	require.Equal(t, datav1.DataExportTask_STATE_SUCCEEDED, item.State)
	item, err = s.resource(export.Task{State: "failed", Code: 8, Reason: biz.ErrExportLimitExceeded.Reason(), Dimension: "rows", Limit: "42"}, nil)
	require.NoError(t, err)
	require.Len(t, item.Error.Details, 1)
	_, err = s.resource(v, biz.ErrUnavailable)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = s.CreateDataExportTask(t.Context(), &datav1.CreateDataExportTaskRequest{RequestId: v.ID.String()})
	require.Error(t, err)
	_, err = s.GetDataExportTask(t.Context(), &datav1.GetDataExportTaskRequest{})
	require.Error(t, err)
	_, err = s.CancelDataExportTask(t.Context(), &datav1.CancelDataExportTaskRequest{})
	require.Error(t, err)
	_, err = s.GenerateDataExportTaskDownloadUrl(t.Context(), &datav1.GenerateDataExportTaskDownloadUrlRequest{})
	require.Error(t, err)
	_, err = s.ListDataExportTasks(t.Context(), &datav1.ListDataExportTasksRequest{})
	require.Error(t, err)
	for _, c := range []listing.FilterCondition{
		{Field: "state", Value: "failed"},
		{Field: "creator", Value: "system:internal"},
		{Field: "creator", Value: "app:bad"},
		{Field: "create_time", Value: "now"},
	} {
		require.Error(t, exportFilters([]listing.FilterCondition{c}))
	}
	valid := []listing.FilterCondition{
		{Field: "state", Value: "STATE_RUNNING"},
		{Field: "creator", Value: "user:" + idgen.NewString()},
		{Field: "create_time", Value: now.Format(time.RFC3339Nano)},
	}
	require.NoError(t, exportFilters(valid))
	require.Equal(t, "running", valid[0].Value)
}

func FuzzExportSelector(f *testing.F) {
	raw, err := proto.Marshal(&datav1.DataExportTask{
		Format: datav1.DataExportTask_FORMAT_CSV,
		Query: &datav1.DataExportQuery{
			Product: "products/" + idgen.NewString(), Devices: []string{"devices/" + idgen.NewString()},
			StartTime: timestamppb.New(time.Unix(1720000000, 0)), EndTime: timestamppb.New(time.Unix(1720000010, 0)),
			Selector: &datav1.DataExportQuery_Raw{Raw: &datav1.RawExport{PropertyIds: []string{"p"}}},
		},
	})
	require.NoError(f, err)
	f.Add(raw, "STATE_RUNNING")
	f.Add([]byte{}, "not a state")
	f.Add([]byte{0xff}, "' OR true")
	f.Fuzz(func(t *testing.T, b []byte, filter string) {
		if len(b) > 32768 || len(filter) > 1024 {
			return
		}
		c := []listing.FilterCondition{{Field: "state", Value: filter}}
		if err := exportFilters(c); err == nil {
			require.NotZero(t, datav1.DataExportTask_State_value[filter])
			require.NotEmpty(t, c[0].Value)
		}
		var in datav1.DataExportTask
		if err := proto.Unmarshal(b, &in); err != nil {
			return
		}
		got, err := exportInput(&in)
		if err != nil {
			return
		}
		require.Empty(t, in.Name)
		require.NotNil(t, in.Query)
		require.Len(t, got.Devices, len(in.Query.Devices))
		require.Equal(t, "products/"+got.ProductID.String(), in.Query.Product)
		for i, d := range got.Devices {
			require.Equal(t, "devices/"+d.String(), in.Query.Devices[i])
		}
		require.Contains(t, []string{
			export.Raw, export.Aggregate, export.State, export.Interpolation, export.Rollup, export.Event, export.Status,
		}, got.Source)
	})
}
