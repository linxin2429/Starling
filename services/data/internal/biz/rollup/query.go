package rollup

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Quality 是每个请求窗口应向调用者明确返回的质量状态。
type Quality int32

// 缺口、未覆盖、未发布和明确空样本相互独立。
const (
	OK Quality = iota + 1
	Empty
	NotCovered
	Pending
	Gap
	Stale
)

// Request 只支持完整、已经闭合的 UTC 时间窗口。
type Request struct {
	Actor       query.Actor
	ProductID   uuid.UUID
	Devices     []uuid.UUID
	Paths       []string
	Granularity string
	query.Range
}

// Validate 按整个请求的设备、属性和时间范围估算返回规模。
func (r Request) Validate(now time.Time) error {
	if err := analytics.ValidateKeys(r.Devices, 100); err != nil {
		return err
	}
	if err := analytics.ValidateKeys(r.Paths, 10); err != nil {
		return err
	}
	step := Step(r.Granularity)
	if step == 0 || r.ProductID == uuid.Nil || !r.Start.Equal(r.Start.UTC().Truncate(step)) ||
		!r.End.Equal(r.End.UTC().Truncate(step)) || !r.Start.Before(r.End) || r.End.After(now) {
		return errorx.InvalidField("time_range", "需要完整且已闭合的 UTC 小时或日")
	}
	if r.Start.Before(now.Add(-3650 * 24 * time.Hour)) {
		return biz.ErrQueryRangeExceeded
	}
	n := int(r.End.Sub(r.Start) / step)
	if n > 10000 || n*len(r.Devices)*len(r.Paths) > 50000 {
		return biz.ErrQueryPointsExceeded
	}
	return nil
}

// Frame 表示时刻上的发布指针。Members 只保存请求设备的名册交集。
type Frame struct {
	ID, PolicyID, GenerationID uuid.UUID
	Start, ComputeTime         time.Time
	Revision                   int64
	Paths                      []string
	State                      string
	Stale, Invalid             bool
	Digest                     [32]byte
	Size, Pages                int
	Members                    map[uuid.UUID]bool
}

// CatalogSnapshot 是主库控制面一次捕获的窗口和名册。Statements 在复验时继续计入总预算。
type CatalogSnapshot struct {
	Frames      []Frame
	Statements  int
	Fingerprint [32]byte
}

// PointerStore 按请求设备的可见范围读取发布指针，在计算返回前复核未切代。
type PointerStore interface {
	Capture(context.Context, Request) (CatalogSnapshot, error)
	Verify(context.Context, Request, CatalogSnapshot) error
}

// PublishedRead 为 TDengine 提供固定的计划范围和候选代次，读取时不猜测最近代。
type PublishedRead struct {
	TenantID, ProductID uuid.UUID
	Devices             []uuid.UUID
	Paths               []string
	Granularity         string
	Generations         []uuid.UUID
	query.Range
	Limit int
}

// Cell 是一个已发布窗口内单个设备和属性的唯一坐标。
type Cell struct {
	GenerationID, DeviceID uuid.UUID
	Path                   string
}

// Row 是回读的时序行，包括显式的零样本。
type Row struct {
	Cell
	Start  time.Time
	Type   tsl.Type
	Metric analytics.Metric
}

// Published 只读 PG 已发布的代次。
type Published interface {
	Published(context.Context, PublishedRead, query.Pending) ([]Row, error)
}

// Point 在不可用的状态下不携带任何观测值。
type Point struct {
	TS, Revision int64
	ComputeTime  time.Time
	Quality      Quality
	Recomputing  bool
	Metric       analytics.Metric
}

// Series 顺序沿用请求的设备和路径。
type Series struct {
	DeviceID uuid.UUID
	Path     string
	Points   []Point
}

// Reader 合并主库名册与时序结果，统一服务于交互查询与导出。
type Reader struct {
	Query     *query.Service
	Pointers  PointerStore
	Store     Published
	Integrity func(context.Context, string)
}

func (r Reader) alarm(ctx context.Context, kind string) {
	if r.Integrity != nil {
		r.Integrity(ctx, kind)
	}
}

// Read 对完整请求复核当前设备权限和字段映射。切代冲突不会返回部分旧结果。
func (r Reader) Read(ctx context.Context, in Request) ([]Series, error) {
	if err := in.Validate(r.Query.Clock.Now()); err != nil {
		return nil, err
	}
	if _, err := r.Query.Visibility.Current(ctx, in.Actor, in.Devices, in.ProductID); err != nil {
		return nil, err
	}
	dir, err := r.Query.Catalog.Directory(ctx, in.Actor.TenantID, in.ProductID)
	if err != nil {
		return nil, err
	}
	fields, err := Fields(dir, in.Paths)
	if err != nil {
		return nil, err
	}
	snap, err := r.Pointers.Capture(ctx, in)
	if err != nil {
		return nil, err
	}
	rows, err := r.fetch(ctx, in, fields, snap.Frames)
	if err != nil {
		if errors.Is(err, ErrIntegrity) {
			r.alarm(ctx, "generation")
			return nil, biz.ErrUnavailable.WithCause(err)
		}
		return nil, err
	}
	if err := r.Pointers.Verify(ctx, in, snap); err != nil {
		return nil, err
	}
	return r.series(ctx, in, snap.Frames, rows), nil
}

func (r Reader) fetch(ctx context.Context, in Request, fields []schema.Field,
	frames []Frame,
) (map[Cell]analytics.Metric, error) {
	limit := min(200, 9999/(len(in.Devices)*len(in.Paths)))
	jobs := make([]PublishedRead, 0, len(frames)/limit+1)
	expected := make(map[uuid.UUID]Frame)
	step := Step(in.Granularity)
	for chunk := range slices.Chunk(frames, limit) {
		read := PublishedRead{
			TenantID: in.Actor.TenantID, ProductID: in.ProductID, Devices: in.Devices, Paths: in.Paths,
			Granularity: in.Granularity, Range: query.Range{
				Start: chunk[0].Start,
				End:   chunk[len(chunk)-1].Start.Add(step),
			},
		}
		for i := range chunk {
			f := &chunk[i]
			if f.GenerationID == uuid.Nil || f.Invalid {
				continue
			}
			if _, duplicate := expected[f.GenerationID]; duplicate {
				return nil, ErrIntegrity
			}
			expected[f.GenerationID] = *f
			read.Generations = append(read.Generations, f.GenerationID)
		}
		if len(read.Generations) == 0 {
			continue
		}
		read.Limit = len(read.Generations)*len(in.Devices)*len(in.Paths) + 1
		jobs = append(jobs, read)
	}
	batches := make([][]Row, len(jobs))
	errs := r.Query.Executor.Run(ctx, in.Actor.TenantID, len(jobs), func(ctx context.Context, i int,
		p query.Pending,
	) error {
		rows, err := r.Store.Published(ctx, jobs[i], p)
		if err != nil {
			return err
		}
		if len(rows) >= jobs[i].Limit {
			return ErrIntegrity
		}
		batches[i] = rows
		return nil
	})
	if err := query.FirstError(errs); err != nil {
		return nil, err
	}
	return verifiedCells(in, fields, jobs, batches, expected)
}

func verifiedCells(in Request, fields []schema.Field, jobs []PublishedRead, batches [][]Row,
	frames map[uuid.UUID]Frame,
) (map[Cell]analytics.Metric, error) {
	out := make(map[Cell]analytics.Metric)
	for i, rows := range batches {
		for j := range rows {
			row := &rows[j]
			frame, ok := frames[row.GenerationID]
			idx := slices.Index(in.Paths, row.Path)
			if !ok || idx < 0 || !slices.Contains(jobs[i].Generations, row.GenerationID) ||
				!row.Start.Equal(frame.Start) ||
				!slices.Contains(in.Devices, row.DeviceID) || !frame.Members[row.DeviceID] ||
				!slices.Contains(frame.Paths, row.Path) ||
				row.Type != fields[idx].Type || !ValidMetric(row.Metric, row.Type, row.Start,
				row.Start.Add(Step(in.Granularity))) {
				return nil, ErrIntegrity
			}
			if _, dup := out[row.Cell]; dup {
				return nil, ErrIntegrity
			}
			out[row.Cell] = row.Metric
		}
	}
	return out, nil
}

func classify(f *Frame, c Cell, rows map[Cell]analytics.Metric) Point {
	point := Point{TS: f.Start.UnixMilli(), Quality: NotCovered}
	if !slices.Contains(f.Paths, c.Path) {
		return point
	}
	point.Revision, point.ComputeTime = f.Revision, f.ComputeTime
	working := f.State == "pending" || f.State == "reading" || f.State == "sealed"
	switch {
	case f.Invalid:
		point.Quality = Gap
	case f.GenerationID == uuid.Nil:
		if f.State == "gap" || f.State == "published" {
			point.Quality = Gap
		} else if working {
			point.Quality = Pending
		}
	case f.Members[c.DeviceID]:
		point.Recomputing = working
		m, ok := rows[c]
		switch {
		case !ok:
			point.Quality = Gap
		case f.Stale || f.State == "gap":
			point.Quality, point.Metric = Stale, m
		case m.Count == 0:
			point.Quality = Empty
		default:
			point.Quality, point.Metric = OK, m
		}
	}
	return point
}

func (r Reader) series(ctx context.Context, in Request, frames []Frame, rows map[Cell]analytics.Metric) []Series {
	out := make([]Series, 0, len(in.Devices)*len(in.Paths))
	var badManifest, missing bool
	for _, id := range in.Devices {
		for _, path := range in.Paths {
			s := Series{DeviceID: id, Path: path, Points: make([]Point, len(frames))}
			for i := range frames {
				f := &frames[i]
				point := classify(f, Cell{f.GenerationID, id, path}, rows)
				badManifest = badManifest || f.Invalid
				missing = missing || point.Quality == Gap && f.GenerationID != uuid.Nil && !f.Invalid
				s.Points[i] = point
			}
			out = append(out, s)
		}
	}
	if badManifest {
		r.alarm(ctx, "manifest")
	}
	if missing {
		r.alarm(ctx, "missing")
	}
	return out
}
