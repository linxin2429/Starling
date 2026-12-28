package service

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// AnalysisService 处理新增的三种非分页历史查询。多个查询服务共用同一并发、授权和结果预算。
type AnalysisService struct {
	datav1.UnimplementedAnalysisServiceServer
	Rollups   rollup.Reader
	Base      *QueryService
	Access    grant.Service
	Analytics *analytics.Service
}

func (s *AnalysisService) strong[T proto.Message](ctx context.Context, kind string, codes []string,
	fn func(context.Context, query.Actor) (T, error),
) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return s.Base.run(ctx, kind, func(ctx context.Context, _ query.Actor) (T, string, error) {
		var out T
		g, err := grant.Caller(ctx, codes, false)
		if err != nil {
			return out, "", err
		}
		err = s.Access.WithCurrent(ctx, "query", g, func(g grant.Snapshot) error {
			var err error
			out, err = fn(ctx, g.Actor())
			return err
		})
		if err == nil && proto.Size(out) > s.Base.data.MaxBytes {
			err = s.Base.data.ResponseTooLarge()
		}
		return out, "", err
	})
}

func stateParams(r *datav1.AnalyzeDeviceStatesRequest) (analytics.StateParams, []string) {
	params := analytics.StateParams{
		Range: query.Range{Start: r.GetStartTime().AsTime(), End: r.GetEndTime().AsTime()},
		Gap:   r.GetMaxGap().AsDuration(), Path: r.GetProperty().GetPropertyPath(),
		Running:      r.GetProperty().GetRunningValues(),
		Connectivity: r.GetConnectivity(), StartEvent: r.GetEventPair().GetStartEventId(),
		StopEvent: r.GetEventPair().GetStopEventId(),
		Size:      int(r.GetCountWindow().GetSize()), Step: int(r.GetCountWindow().GetStep()),
	}
	code := grant.Property
	switch {
	case params.Connectivity:
		code = grant.Status
	case r.GetEventPair() != nil:
		code = grant.Events
	}
	return params, []string{grant.State, code}
}

// AnalyzeDeviceStates 按离散属性、连接状态或配对事件读取整段原始证据。
func (s *AnalysisService) AnalyzeDeviceStates(ctx context.Context, r *datav1.AnalyzeDeviceStatesRequest) (
	*datav1.AnalyzeDeviceStatesResponse, error,
) {
	p, codes := stateParams(r)
	return s.strong(ctx, "state", codes, func(ctx context.Context, a query.Actor) (
		*datav1.AnalyzeDeviceStatesResponse, error,
	) {
		id, err := queryID(r.GetParent(), "devices/", "")
		if err != nil {
			return nil, err
		}
		got, err := s.Analytics.Analyze(ctx, analytics.StateRequest{Actor: a, DeviceID: id, StateParams: p})
		if err != nil {
			return nil, err
		}
		return stateResponse(got), nil
	})
}

func instant(ms int64) *timestamppb.Timestamp { return timestamppb.New(time.UnixMilli(ms)) }
func millis(ms int64) *durationpb.Duration {
	return durationpb.New(time.Duration(ms) * time.Millisecond)
}

func stateResponse(v analytics.States) *datav1.AnalyzeDeviceStatesResponse {
	out := &datav1.AnalyzeDeviceStatesResponse{
		LookbackClipped: v.LookbackClipped, UnknownDuration: millis(v.Unknown),
		Segments: make([]*datav1.StateSegment, len(v.Segments)), Totals: make([]*datav1.StateTotal, len(v.Totals)),
		Transitions:  make([]*datav1.StateTransition, len(v.Transitions)),
		CountWindows: make([]*datav1.StateCountWindow, len(v.Windows)),
	}
	if v.Prefix != nil {
		out.PrefixVerified = new(v.Prefix.Verified)
		if v.Prefix.Verified {
			out.PrefixTime = queryTime(v.Prefix.CutAt)
		}
	}
	if v.HasRunning {
		out.RunningDuration, out.StoppedDuration = millis(v.Running), millis(v.Stopped)
	}
	for i, x := range v.Segments {
		out.Segments[i] = &datav1.StateSegment{
			StartTime: instant(x.Start), EndTime: instant(x.End), State: propertyValue(x.Value),
			Duration: millis(x.End - x.Start), ObservationCount: x.Count, CarriedIn: x.Carried,
			Unknown: x.Value == nil,
		}
	}
	for i, x := range v.Totals {
		out.Totals[i] = &datav1.StateTotal{State: propertyValue(x.Value), Duration: millis(x.Duration)}
	}
	for i, x := range v.Transitions {
		out.Transitions[i] = &datav1.StateTransition{
			ChangeTime:    instant(x.TS),
			PreviousState: propertyValue(x.From), CurrentState: propertyValue(x.To),
		}
		out.TransitionCount++
	}
	for i, x := range v.Windows {
		w := &datav1.StateCountWindow{
			StartTime: instant(x.Start), EndTime: instant(x.End), LastValue: propertyValue(x.Last),
			TransitionCount: x.Changes, Duration: millis(x.End - x.Start),
			Frequencies: make([]*datav1.StateFrequency, len(x.Frequencies)),
		}
		for j, f := range x.Frequencies {
			w.Frequencies[j] = &datav1.StateFrequency{Value: propertyValue(f.Value), Count: f.Count}
		}
		out.CountWindows[i] = w
	}
	return out
}

// InterpolatePropertyRecords 在用户发起的时间网格合并多库观测。
func (s *AnalysisService) InterpolatePropertyRecords(ctx context.Context,
	r *datav1.InterpolatePropertyRecordsRequest) (
	*datav1.InterpolatePropertyRecordsResponse, error,
) {
	return s.strong(ctx, "interpolation", []string{grant.Property}, func(ctx context.Context, a query.Actor) (
		*datav1.InterpolatePropertyRecordsResponse, error,
	) {
		product, err := queryID(r.GetParent(), "products/", "")
		if err != nil {
			return nil, err
		}
		ids, err := queryDevices(r.GetDevices(), "")
		if err != nil {
			return nil, err
		}
		grid := analytics.Grid{
			Range: query.Range{Start: r.GetStartTime().AsTime(), End: r.GetEndTime().AsTime()},
			Gap:   r.GetMaxGap().AsDuration(), Step: r.GetStep().AsDuration(), Mode: analytics.Mode(r.GetMode()),
		}
		got, err := s.Analytics.Interpolate(ctx, analytics.GridRequest{
			Actor: a, ProductID: product, IDs: ids,
			Paths: r.GetPropertyPaths(), Grid: grid,
		})
		if err != nil {
			return nil, err
		}
		out := &datav1.InterpolatePropertyRecordsResponse{Series: make([]*datav1.InterpolatedSeries, len(got))}
		for i, item := range got {
			out.Series[i] = seriesProto(item)
		}
		return out, nil
	})
}

func seriesProto(x analytics.Series) *datav1.InterpolatedSeries {
	out := &datav1.InterpolatedSeries{
		Device: "devices/" + x.DeviceID.String(), PropertyPath: x.Path,
		Points: make([]*datav1.InterpolatedPoint, len(x.Points)), LookbackClipped: x.LookbackClipped,
		LookaheadClipped: x.LookaheadClipped,
	}
	for i, p := range x.Points {
		v := &datav1.InterpolatedPoint{
			Ts: p.TS, Value: propertyValue(p.Value),
			Quality: datav1.InterpolationQuality(p.Quality),
		}
		if p.Quality == analytics.Observed || p.Quality == analytics.FromBoth || p.Quality == analytics.FromLeft {
			v.LeftTs = new(p.Left)
		}
		if p.Quality == analytics.Observed || p.Quality == analytics.FromBoth || p.Quality == analytics.FromRight {
			v.RightTs = new(p.Right)
		}
		out.Points[i] = v
	}
	return out
}
