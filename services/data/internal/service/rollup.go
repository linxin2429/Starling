package service

import (
	"context"
	"strings"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// QueryPropertyRollups 在全部设备当前可见时查询明确发布的统计分量与质量。
func (s *AnalysisService) QueryPropertyRollups(ctx context.Context, r *datav1.QueryPropertyRollupsRequest) (
	*datav1.QueryPropertyRollupsResponse, error,
) {
	return s.strong(ctx, "rollup", []string{grant.Property}, func(ctx context.Context,
		a query.Actor,
	) (*datav1.QueryPropertyRollupsResponse, error) {
		pid, err := queryID(r.GetParent(), "products/", "")
		if err != nil {
			return nil, err
		}
		devices, err := queryDevices(r.GetDevices(), "")
		if err != nil {
			return nil, err
		}
		in := rollup.Request{
			Actor: a, ProductID: pid, Devices: devices, Paths: r.GetPropertyPaths(),
			Granularity: strings.ToLower(strings.TrimPrefix(r.GetGranularity().String(), "ROLLUP_GRANULARITY_")),
			Range:       query.Range{Start: r.GetStartTime().AsTime(), End: r.GetEndTime().AsTime()},
		}
		series, err := s.Rollups.Read(ctx, in)
		if err != nil {
			return nil, err
		}
		out := &datav1.QueryPropertyRollupsResponse{Series: make([]*datav1.RollupSeries, len(series))}
		for i, item := range series {
			row := &datav1.RollupSeries{
				Device: "devices/" + item.DeviceID.String(), PropertyPath: item.Path,
				Windows: make([]*datav1.RollupWindow, len(item.Points)),
			}
			for j := range item.Points {
				row.Windows[j] = rollupProto(&item.Points[j])
			}
			out.Series[i] = row
		}
		return out, nil
	})
}

func rollupProto(p *rollup.Point) *datav1.RollupWindow {
	out := &datav1.RollupWindow{
		Ts: p.TS, Revision: p.Revision, ComputeTime: queryTime(p.ComputeTime),
		Quality: datav1.RollupQuality(p.Quality), Recomputing: p.Recomputing,
	}
	m := p.Metric
	if (p.Quality == rollup.OK || p.Quality == rollup.Stale) && m.Count > 0 {
		out.SampleCount = m.Count
		out.ValueSum, out.Average = new(m.Total()), new(m.Total()/float64(m.Count))
		out.FirstTs, out.LastTs = new(m.FirstTS), new(m.LastTS)
		out.Minimum, out.Maximum = propertyValue(m.Min), propertyValue(m.Max)
		out.FirstValue, out.LastValue = propertyValue(m.First), propertyValue(m.Last)
	}
	return out
}
