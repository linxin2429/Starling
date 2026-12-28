package export

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// Position 指向第一条尚未完成的设备。流水保留复合键，整序列按选择器内的请求顺序编号。
type Position struct {
	Device int
	After  query.Cursor
}

func (s Selection) header() []string {
	switch s.Source {
	case Raw:
		return append([]string{"device", "ts"}, s.Paths...)
	case Event:
		return []string{"device", "time", "mid", "level", "event_id"}
	case Status:
		return []string{"device", "time", "mid", "state", "epoch", "reason"}
	case Aggregate:
		return []string{"device", "path", "function", "ts", "value"}
	case Interpolation:
		return []string{"device", "path", "ts", "value", "quality", "left_ts", "right_ts"}
	case State:
		return []string{"device", "row_kind", "start", "end", "state", "from", "source", "duration_ms", "count"}
	case Rollup:
		return []string{
			"device", "path", "granularity", "ts", "revision", "quality", "compute_time", "recomputing",
			"count", "sum", "min", "max", "first", "last", "first_ts", "last_ts", "avg",
		}
	default:
		return nil
	}
}

func integer(n int64) string { return strconv.FormatInt(n, 10) }

func value(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func (s Selection) device(i int) string { return "devices/" + s.Devices[i].String() }

// Page 只按完整时间或复合键推进。扩展列、重复时刻及跨库合并由交互式读路径统一处理。
func (r Reader) Page(ctx context.Context, a query.Actor, s Selection, pos Position, n int,
	emit func(query.Cursor, []string) error,
) (bool, error) {
	page := query.Page{Range: s.Range, After: pos.After, Ascending: true, Limit: n}
	if !page.After.TS.IsZero() {
		page.Start = page.After.TS
	}
	id, name := s.Devices[pos.Device], s.device(pos.Device)
	if s.Source == Raw {
		rows, err := r.Query.Raw(ctx, query.RawRequest{Actor: a, DeviceID: id, Properties: s.Paths, Page: page})
		if err != nil {
			return false, err
		}
		for _, v := range rows.Items {
			row := []string{name, integer(v.TS)}
			for _, path := range s.Paths {
				row = append(row, value(v.Values[path]))
			}
			if err := emit(query.Cursor{TS: time.UnixMilli(v.TS).UTC()}, row); err != nil {
				return false, err
			}
		}
		return rows.More, nil
	}
	return r.logs(ctx, a, s, pos, page, emit)
}

func (r Reader) logs(ctx context.Context, a query.Actor, s Selection, pos Position, page query.Page,
	emit func(query.Cursor, []string) error,
) (bool, error) {
	id, name := s.Devices[pos.Device], s.device(pos.Device)
	filter := query.Filter{Kind: query.StatusLog}
	if s.Source == Event {
		filter = query.Filter{Kind: query.EventLog, EventID: s.EventID, Level: s.Level}
	}
	rows, more, err := r.Query.Logs(ctx, query.LogRequest{Actor: a, DeviceID: id, Page: page, Filter: filter})
	if err != nil {
		return false, err
	}
	for i := range rows {
		v := &rows[i]
		row := []string{name, integer(v.TS.UnixMilli()), v.MID.String()}
		switch {
		case s.Source == Event && v.Event != nil:
			row = append(row, v.Event.Level, v.Event.ID)
		case s.Source == Status && v.Status != nil:
			row = append(row, v.Status.State, integer(v.Status.Epoch), v.Status.Reason)
		default:
			return false, biz.ErrUnavailable
		}
		if err := emit(v.Cursor, row); err != nil {
			return false, err
		}
	}
	return more, nil
}

// Series 整序列计算一次，避免分页截断前向、后向与线性填充。不同序列随后按时刻归并。
func (r Reader) Series(ctx context.Context, a query.Actor, s Selection, pos Position, index int,
	emit func(int64, []string) error,
) error {
	device, name := s.Devices[pos.Device], s.device(pos.Device)
	switch s.Source {
	case Aggregate:
		return r.aggregateRows(ctx, a, s, pos, index, emit)
	case State:
		st, err := r.Analytics.Analyze(ctx, analytics.StateRequest{
			Actor: a, DeviceID: device,
			StateParams: s.state(),
		})
		if err != nil {
			return err
		}
		return stateRows(s, name, st, emit)
	case Interpolation:
		q := analytics.GridRequest{
			Actor: a, ProductID: s.ProductID, IDs: s.Devices[pos.Device : pos.Device+1],
			Paths: s.Paths[index : index+1], Grid: s.grid(),
		}
		rows, err := r.Analytics.Interpolate(ctx, q)
		if err != nil {
			return err
		}
		for _, series := range rows {
			for _, p := range series.Points {
				if err := emit(p.TS, gridRow(name, series.Path, p)); err != nil {
					return err
				}
			}
		}
	case Rollup:
		return r.windows(ctx, s.rollup(a, device, s.Paths[index]), name, emit)
	default:
		return biz.ErrUnavailable
	}
	return nil
}

func gridRow(device, path string, p analytics.Point) []string {
	quality := [...]string{"", "OBSERVED", "MISSING", "PREVIOUS", "NEXT", "LINEAR"}
	row := []string{device, path, integer(p.TS), value(p.Value), quality[p.Quality], "", ""}
	if p.Quality != analytics.Missing {
		if p.Quality != analytics.FromRight {
			row[5] = integer(p.Left)
		}
		if p.Quality != analytics.FromLeft {
			row[6] = integer(p.Right)
		}
	}
	return row
}

func stateRows(s Selection, device string, st analytics.States, emit func(int64, []string) error) error {
	source := s.Path
	if s.Connectivity {
		source = "connectivity"
	} else if source == "" {
		source = s.StartEvent + "/" + s.StopEvent
	}
	segments, changes := st.Segments, st.Transitions
	for len(segments) > 0 || len(changes) > 0 {
		var err error
		if len(changes) == 0 || len(segments) > 0 && segments[0].Start <= changes[0].TS {
			p := segments[0]
			segments = segments[1:]
			err = emit(p.Start, []string{
				device, "segment", integer(p.Start), integer(p.End), value(p.Value), "", source,
				integer(p.End - p.Start), integer(int64(p.Count)),
			})
		} else {
			p := changes[0]
			changes = changes[1:]
			err = emit(p.TS, []string{
				device, "transition", integer(p.TS), "", value(p.To), value(p.From),
				source, "", "1",
			})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (r Reader) windows(ctx context.Context, q rollup.Request, device string, emit func(int64,
	[]string) error,
) error {
	end, step := q.End, rollup.Step(q.Granularity)
	width := step * 200
	for q.Start.Before(end) {
		q.End = q.Start.Add(width)
		if q.End.After(end) {
			q.End = end
		}
		rows, err := r.Rollups.Read(ctx, q)
		if errors.Is(err, biz.ErrRosterBudgetExceeded) && width > step {
			width = max(step, (width/step/2)*step)
			continue
		}
		if err != nil {
			return err
		}
		for _, series := range rows {
			for i := range series.Points {
				p := &series.Points[i]
				if err := emit(p.TS, rollupRow(device, series.Path, q.Granularity, p)); err != nil {
					return err
				}
			}
		}
		q.Start = q.End
	}
	return nil
}

func rollupRow(device, path, grain string, p *rollup.Point) []string {
	quality := [...]string{"", "OK", "EMPTY", "NOT_COVERED", "PENDING", "GAP", "STALE"}
	row := []string{
		device, path, grain, integer(p.TS), "", quality[p.Quality], "", "", "", "", "", "", "", "",
		"", "", "",
	}
	if p.Revision <= 0 || p.Quality == rollup.NotCovered || p.Quality == rollup.Pending {
		return row
	}
	row[4] = integer(p.Revision)
	row[6] = integer(p.ComputeTime.UnixMilli())
	row[7] = strconv.FormatBool(p.Recomputing)
	if p.Quality != rollup.OK && p.Quality != rollup.Stale {
		return row
	}
	m := &p.Metric
	row[8] = integer(m.Count)
	if m.Count > 0 {
		sum := value(m.Total())
		if m.Integer != nil {
			sum = m.Integer.String()
		}
		copy(row[9:], []string{
			sum, value(m.Min), value(m.Max), value(m.First), value(m.Last),
			integer(m.FirstTS), integer(m.LastTS), value(m.Total() / float64(m.Count)),
		})
	}
	return row
}

func (r Reader) aggregateRows(ctx context.Context, a query.Actor, s Selection, pos Position, index int,
	emit func(int64, []string) error,
) error {
	device, name := s.Devices[pos.Device], s.device(pos.Device)
	path, fn := s.Paths[index/len(s.Functions)], s.Functions[index%len(s.Functions)]
	names := [...]string{"", "AVG", "MIN", "MAX", "SUM", "COUNT", "FIRST", "LAST", "TWA", "SPREAD", "DIFF"}
	rows, err := r.Query.Aggregate(ctx, s.aggregate(a, device, path, fn))
	if err != nil {
		return err
	}
	for _, series := range rows {
		for _, p := range series.Samples {
			if err := emit(p.TS, []string{name, path, names[fn], integer(p.TS), value(p.Value)}); err != nil {
				return err
			}
		}
	}
	return nil
}
