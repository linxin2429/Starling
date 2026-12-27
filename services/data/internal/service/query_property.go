package service

import (
	"context"
	"maps"
	"slices"
	"time"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func propertyValue(value any) *datav1.PropertyValue {
	out := &datav1.PropertyValue{}
	switch x := value.(type) {
	case int64:
		out.Value = &datav1.PropertyValue_IntValue{IntValue: x}
	case float64:
		out.Value = &datav1.PropertyValue_DoubleValue{DoubleValue: x}
	case bool:
		out.Value = &datav1.PropertyValue_BoolValue{BoolValue: x}
	case string:
		out.Value = &datav1.PropertyValue_StringValue{StringValue: x}
	case query.JSON:
		out.Value = &datav1.PropertyValue_JsonValue{JsonValue: string(x)}
	default:
		return nil
	}
	return out
}

func (s *QueryService) latest(ctx context.Context, a query.Actor, names, ids []string) (
	[]*datav1.LatestProperties, string, error,
) {
	devices, err := queryDevices(names, "/latestProperties")
	if err != nil {
		return nil, "", err
	}
	r, err := s.data.Latest(ctx, query.LatestRequest{Actor: a, IDs: devices, Properties: ids})
	if err != nil {
		return nil, "", err
	}
	out := make([]*datav1.LatestProperties, len(r.Items))
	var result string
	if r.Fallback {
		result = "fallback"
	}
	for i, name := range names {
		snapshot := r.Items[i]
		row := &datav1.LatestProperties{Name: name, Incomplete: !snapshot.Complete}
		if row.Incomplete {
			result = "incomplete"
		}
		for _, id := range slices.Sorted(maps.Keys(snapshot.Values)) {
			v := snapshot.Values[id]
			sample := &datav1.PropertySample{PropertyId: id, Ts: v.TS, Value: propertyValue(v.Value)}
			row.Samples = append(row.Samples, sample)
		}
		out[i] = row
	}
	return out, result, nil
}

// GetLatestProperties 返回单设备最新值。
func (s *QueryService) GetLatestProperties(ctx context.Context, r *datav1.GetLatestPropertiesRequest) (
	*datav1.LatestProperties, error,
) {
	return s.run(ctx, "latest", func(ctx context.Context, a query.Actor) (*datav1.LatestProperties, string, error) {
		rows, result, err := s.latest(ctx, a, []string{r.Name}, r.PropertyIds)
		if err != nil {
			return nil, "", err
		}
		return rows[0], result, nil
	})
}

// BatchGetLatestProperties 按设备输入顺序返回最新值，各设备的完整性独立计算。
func (s *QueryService) BatchGetLatestProperties(ctx context.Context, r *datav1.BatchGetLatestPropertiesRequest) (
	*datav1.BatchGetLatestPropertiesResponse, error,
) {
	return s.run(ctx, "latest", func(ctx context.Context, a query.Actor) (
		*datav1.BatchGetLatestPropertiesResponse, string, error,
	) {
		rows, result, err := s.latest(ctx, a, r.Names, r.PropertyIds)
		return &datav1.BatchGetLatestPropertiesResponse{LatestProperties: rows}, result, err
	})
}

// ListPropertyRecords 以完整采样时刻为分页单位。
func (s *QueryService) ListPropertyRecords(ctx context.Context, r *datav1.ListPropertyRecordsRequest) (
	*datav1.ListPropertyRecordsResponse, error,
) {
	return s.run(ctx, "raw", func(ctx context.Context, a query.Actor) (
		*datav1.ListPropertyRecordsResponse, string, error,
	) {
		page, err := s.resolvePage(a, r, "raw", r.PropertyIds...)
		if err != nil {
			return nil, "", err
		}
		req := query.RawRequest{Actor: a, DeviceID: page.device, Page: page.Page, Properties: r.PropertyIds}
		rows, err := s.data.Raw(ctx, req)
		if err != nil {
			return nil, "", err
		}
		items := make([]*datav1.PropertyRecord, len(rows.Items))
		for i, row := range rows.Items {
			values := make(map[string]*datav1.PropertyValue, len(row.Values))
			for id, v := range row.Values {
				values[id] = propertyValue(v)
			}
			items[i] = &datav1.PropertyRecord{Ts: row.TS, Values: values}
		}
		out := &datav1.ListPropertyRecordsResponse{}
		last := func(i int) query.Cursor {
			return query.Cursor{TS: time.UnixMilli(rows.Items[i].TS)}
		}
		out.PropertyRecords, out.NextPageToken, err = page.finish(items, rows.More, s.data.MaxBytes, last)
		return out, "", err
	})
}

// AggregatePropertyRecords 将窗口聚合转换为按设备、路径和函数排列的系列。
func (s *QueryService) AggregatePropertyRecords(ctx context.Context, r *datav1.AggregatePropertyRecordsRequest) (
	*datav1.AggregatePropertyRecordsResponse, error,
) {
	return s.run(ctx, "aggregate", func(ctx context.Context, a query.Actor) (
		*datav1.AggregatePropertyRecordsResponse, string, error,
	) {
		product, err := queryID(r.Parent, "products/", "")
		if err != nil {
			return nil, "", err
		}
		devices, err := queryDevices(r.Devices, "")
		if err != nil {
			return nil, "", err
		}
		fns := make([]query.Function, len(r.Functions))
		for i, f := range r.Functions {
			fns[i] = query.Function(f)
		}
		rows, err := s.data.Aggregate(ctx, query.AggregateRequest{
			Actor: a, ProductID: product, DeviceIDs: devices, Paths: r.PropertyPaths, Functions: fns,
			Range:    query.Range{Start: ceilMilli(r.StartTime.AsTime()), End: ceilMilli(r.EndTime.AsTime())},
			Interval: r.Interval.AsDuration(), TimeZone: r.TimeZone, Fill: query.Fill(r.Fill),
		})
		if err != nil {
			return nil, "", err
		}
		out := &datav1.AggregatePropertyRecordsResponse{Series: make([]*datav1.PropertySeries, len(rows))}
		for i, s := range rows {
			row := &datav1.PropertySeries{
				Device: "devices/" + s.DeviceID.String(), PropertyPath: s.Path,
				AggregateFunction: datav1.AggregateFunction(s.Function),
				Windows:           make([]*datav1.PropertyWindow, len(s.Samples)),
			}
			for j, sample := range s.Samples {
				row.Windows[j] = &datav1.PropertyWindow{Ts: sample.TS, Value: propertyValue(sample.Value)}
			}
			out.Series[i] = row
		}
		return out, "", nil
	})
}
