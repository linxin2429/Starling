package analytics

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// GridRequest 指定一个产品下的设备和路径，Actor 必须来自本次授权复核。
type GridRequest struct {
	Actor     query.Actor
	ProductID uuid.UUID
	IDs       []uuid.UUID
	Paths     []string
	Grid
}

// Interpolate 先验证整个设备集及数值路径，再按设备、路径顺序读取原始观测。
func (s *Service) Interpolate(ctx context.Context, r GridRequest) ([]Series, error) {
	now := s.Query.Clock.Now().UTC().Truncate(time.Millisecond)
	if err := ValidateRange(r.Range, now, 31*24*time.Hour); err != nil {
		return nil, err
	}
	if err := r.Validate(len(r.IDs), len(r.Paths)); err != nil {
		return nil, err
	}
	if err := ValidateKeys(r.Paths, 10); err != nil {
		return nil, err
	}
	if err := ValidateKeys(r.IDs, 100); err != nil {
		return nil, err
	}
	if r.ProductID == uuid.Nil {
		return nil, invalid("产品不能为空")
	}
	if _, err := s.Query.Visibility.Current(ctx, r.Actor, r.IDs, r.ProductID); err != nil {
		return nil, err
	}
	dir, err := s.Query.Catalog.Directory(ctx, r.Actor.TenantID, r.ProductID)
	if err != nil {
		return nil, err
	}
	st := s.stream(now)
	defer s.record(ctx, "interpolation", st)
	for range 2 {
		out, err := s.grids(ctx, r, dir, st)
		if !errors.Is(err, errChanged) {
			return out, err
		}
	}
	return nil, biz.ErrUnavailable
}

func (s *Service) grids(ctx context.Context, r GridRequest, dir schema.Directory, st *Stream) ([]Series, error) {
	guards := make([]guard, len(r.Paths))
	fields := make([]schema.Field, len(r.Paths))
	for i, path := range r.Paths {
		col, err := query.ResolveColumn(dir, path, []query.Function{query.Sum}, query.None)
		if err != nil {
			return nil, err
		}
		fields[i] = col
		g, err := s.guard(ctx, coverage.Request{
			TenantID: r.Actor.TenantID, ProductID: r.ProductID,
			Source: coverage.Raw, Path: path, Start: r.Start, End: r.End,
		}, st.Now)
		if err != nil {
			return nil, err
		}
		from, to := r.anchorBounds(g.proof.CompleteFrom, st.Now)
		if err := g.expand(ctx, s.Proofs, from, to); err != nil {
			return nil, err
		}
		guards[i] = g
	}
	out := make([]Series, 0, len(r.Paths)*len(r.IDs))
	for _, id := range r.IDs {
		for i, path := range r.Paths {
			d := query.Target{DeviceID: id, ProductID: r.ProductID}
			read := DeviceRead(r.Actor.TenantID, d, r.Range, fields[i])
			series, err := st.grid(ctx, r.Grid, read, guards[i])
			if err != nil {
				return nil, err
			}
			series.DeviceID, series.Path = id, path
			out = append(out, series)
		}
	}
	for i := range guards {
		if err := guards[i].verify(ctx, s.Proofs); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// 单侧模式只核对实际需要的一侧锚点。右端开区间加一个毫秒，以包含恰在请求时刻的点。
func (g Grid) anchorBounds(first, now time.Time) (time.Time, time.Time) {
	a, b := g.Start, g.End
	if g.Mode != Next {
		a = later(a.Add(-g.Gap), first)
	}
	if g.Mode != Previous {
		b = b.Add(g.Gap)
		if b.After(now) {
			b = now.Add(time.Millisecond)
		}
	}
	return a, b
}

func later(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (s *Stream) grid(ctx context.Context, g Grid, r SampleRead, proof guard) (Series, error) {
	b := g.builder()
	dbs := proof.proof.Databases
	if g.Mode != Next && proof.req.Start.Before(g.Start) {
		before := r
		before.Start, before.End = proof.req.Start, g.Start
		x, err := s.Anchor(ctx, before, dbs, false)
		if err != nil {
			return Series{}, err
		}
		if x.Value != nil {
			b.left = x.observation()
		}
	}
	if err := s.Walk(ctx, r, dbs, func(x Sample) error { return b.add(x.observation()) }); err != nil {
		return Series{}, err
	}
	if b.next < b.end {
		right := observation{ts: b.end}
		if g.Mode != Previous && proof.req.End.After(g.End) {
			r.Start, r.End = g.End, proof.req.End
			x, err := s.Anchor(ctx, r, dbs, true)
			if err != nil {
				return Series{}, err
			}
			if x.Value != nil {
				right = x.observation()
			}
		}
		if err := b.add(right); err != nil {
			return Series{}, err
		}
	}
	return g.series(b.points, proof.req), nil
}

func (g Grid) series(points []Point, req coverage.Request) Series {
	return Series{
		Points:           points,
		LookbackClipped:  g.Mode != Next && req.Start.After(g.Start.Add(-g.Gap)),
		LookaheadClipped: g.Mode != Previous && req.End.Before(g.End.Add(g.Gap)),
	}
}
