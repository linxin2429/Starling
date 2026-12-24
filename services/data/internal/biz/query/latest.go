package query

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Sample 为单属性的最新取值，Value 只允许 int64、float64、bool、string 和 JSON。
type Sample struct {
	TS    int64
	Value any
}

// Samples 按属性标识符保存最新取值。
type Samples map[string]Sample

// Snapshot 是单台设备的可读快照。Complete 只有成功回填或成功补查全部库后才为真。
type Snapshot struct {
	Values   Samples
	Complete bool
}

// Snapshots 为最新值的只读访问接口。
type Snapshots interface {
	Get(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, properties []string) (map[uuid.UUID]Snapshot, error)
}

// LatestRequest 要求所有设备可见，每个属性至少出现在一个产品的已发布目录中。
type LatestRequest struct {
	Actor      Actor
	IDs        []uuid.UUID
	Properties []string
}

// LatestResult 按请求顺序返回设备最新值。Fallback 指示本次完全依赖时序库。
type LatestResult struct {
	Items    []Snapshot
	Fallback bool
}

type supplement struct {
	origin Origin
	dir    schema.Directory
	index  int
}

func (s *Service) directories(ctx context.Context, r LatestRequest, targets []Target, items []Snapshot,
) (map[uuid.UUID]schema.Directory, error) {
	dirs := make(map[uuid.UUID]schema.Directory)
	found := make(map[string]bool, len(r.Properties))
	for i, t := range targets {
		if len(r.Properties) == 0 && items[i].Complete {
			continue
		}
		if _, ok := dirs[t.ProductID]; ok {
			continue
		}
		dir, err := s.Catalog.Directory(ctx, r.Actor.TenantID, t.ProductID)
		if err != nil {
			return nil, err
		}
		dirs[t.ProductID] = subset(dir, r.Properties)
		for id := range dirs[t.ProductID] {
			found[id] = true
		}
	}
	missing := slices.DeleteFunc(slices.Clone(r.Properties), func(id string) bool { return found[id] })
	if len(missing) > 0 {
		return nil, missingProperties(missing)
	}
	return dirs, nil
}

func cached(targets []Target, live map[uuid.UUID]Snapshot, fallback bool) (LatestResult, []int) {
	out := LatestResult{Items: make([]Snapshot, len(targets)), Fallback: fallback}
	var needed []int
	for i, t := range targets {
		if !out.Fallback {
			out.Items[i] = live[t.DeviceID]
			out.Items[i].Values = maps.Clone(out.Items[i].Values)
		}
		if !out.Items[i].Complete {
			needed = append(needed, i)
		}
	}
	return out, needed
}

// Latest 先按可见性批量读取。未回填的设备才补查，在全部相关库成功后才合并。
func (s *Service) Latest(ctx context.Context, r LatestRequest) (LatestResult, error) {
	targets, err := s.Visibility.Resolve(ctx, r.Actor, r.IDs, uuid.Nil)
	if err != nil {
		return LatestResult{}, err
	}
	live, cacheErr := s.Live.Get(ctx, r.Actor.TenantID, r.IDs, r.Properties)
	out, needed := cached(targets, live, cacheErr != nil)
	if len(needed) == 0 && len(r.Properties) == 0 {
		return out, nil
	}
	dirs, err := s.directories(ctx, r, targets, out.Items)
	if err != nil {
		return LatestResult{}, err
	}
	if len(r.Properties) > 0 {
		out.filter(targets, dirs)
	}
	if len(needed) == 0 {
		return out, nil
	}
	dbs, err := s.Databases(ctx, r.Actor.TenantID, false)
	if err != nil {
		if out.Fallback {
			return LatestResult{}, err
		}
		return out, nil
	}
	jobs := make([]supplement, 0, len(needed)*len(dbs))
	for _, i := range needed {
		t := targets[i]
		dir := dirs[t.ProductID]
		if len(dir) == 0 {
			out.Items[i].Complete = true
			continue
		}
		for _, db := range dbs {
			jobs = append(jobs, supplement{Origin{r.Actor.TenantID, t, db}, dir, i})
		}
	}
	if err := s.complete(ctx, r.Actor.TenantID, jobs, out); err != nil {
		return LatestResult{}, err
	}
	return out, nil
}

func (out LatestResult) filter(targets []Target, dirs map[uuid.UUID]schema.Directory) {
	for i, t := range targets {
		for key := range out.Items[i].Values {
			if _, ok := dirs[t.ProductID][key]; !ok {
				delete(out.Items[i].Values, key)
			}
		}
	}
}

func (s *Service) complete(ctx context.Context, tenant uuid.UUID, jobs []supplement, out LatestResult) error {
	now := s.Clock.Now()
	values := make([]Samples, len(jobs))
	errs := s.Executor.Run(ctx, tenant, len(jobs), func(ctx context.Context, i int, pending Pending) error {
		job := jobs[i]
		v, err := s.Store.Latest(ctx, job.origin, job.dir, now, pending)
		values[i] = v
		return err
	})
	if err := FirstError(errs); out.Fallback && err != nil {
		if errors.Is(err, biz.ErrRateLimited) {
			return err
		}
		return biz.ErrUnavailable.WithCause(err)
	}
	failed := make([]bool, len(out.Items))
	for i, err := range errs {
		if err != nil {
			failed[jobs[i].index] = true
		}
	}
	// 同时刻优先取 Valkey 中刚写入的上报。时序库间从新到旧依次合并。
	for i := len(jobs) - 1; i >= 0; i-- {
		idx := jobs[i].index
		if failed[idx] {
			continue
		}
		mergeLatest(&out.Items[idx], values[i])
	}
	return nil
}

func mergeLatest(dst *Snapshot, src Samples) {
	if dst.Values == nil {
		dst.Values = make(Samples, len(src))
	}
	for id, v := range src {
		if prev, ok := dst.Values[id]; !ok || v.TS > prev.TS {
			dst.Values[id] = v
		}
	}
	dst.Complete = true
}
