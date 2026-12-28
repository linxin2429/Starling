package rollup

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Windows 控制候选代的分页、封页、确认、发布和放弃。
type Windows interface {
	ClaimWindow(context.Context, uuid.UUID) (Window, error)
	CommitBatch(context.Context, Window, Batch, string, []coverage.Snapshot) error
	Manifest(context.Context, Window) (Roster, bool, error)
	Publish(context.Context, Window, Roster, []coverage.Snapshot) error
	Reject(context.Context, Window, error) error
	Suspend(context.Context, Plan, string) error
}

// Raw 只从普通属性表读取，严格区分缺表与空结果。
type Raw interface {
	analytics.Samples
	RollupRaw(context.Context, query.AggregateRead, query.Pending) ([]query.Bucket, error)
}

// Compute 是 API 单元每个计算 worker 共享的依赖。
type Compute struct {
	Internal InternalGate
	Access   grant.Service
	Query    *query.Service
	Proofs   analytics.Proofs
	Raw      Raw
	Windows  Windows
	Stage    Staging
	Observe  func(context.Context, string, string, time.Duration)
	Fallback func(context.Context, string)
}

// Run 在租约内处理单页或切换一代。计算超时后只允许用原调用剩余时限提交失败。
func (c Compute) Run(ctx context.Context, tenant uuid.UUID) (bool, error) {
	if !c.Internal.includes(tenant) {
		return false, nil
	}
	w, err := c.Windows.ClaimWindow(ctx, tenant)
	if err != nil || w.ID == uuid.Nil {
		return false, err
	}
	if w.Plan.Grant.TenantID != tenant {
		return false, biz.ErrPermissionDenied
	}
	work, cancel := context.WithTimeout(query.WithWorkload(ctx, query.Rollup), 60*time.Second)
	defer cancel()
	err = c.process(work, w)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, errPaused) {
		return false, nil
	}
	if errors.Is(err, biz.ErrPermissionDenied) || errors.Is(err, biz.ErrQuotaExceeded) {
		return true, c.Windows.Suspend(ctx, w.Plan, errorx.ReasonOf(err))
	}
	if c.Observe != nil {
		result := "stale"
		if Permanent(w, err) {
			result = "gap"
		}
		if errors.Is(err, ErrIntegrity) {
			result = "invalid"
		}
		c.Observe(ctx, w.Granularity, result, 0)
	}
	return true, errors.Join(err, c.Windows.Reject(ctx, w, err))
}

// Permanent 区分不可恢复的整窗缺口和仍可使用原始数据重算的依赖故障。
func Permanent(w Window, err error) bool {
	return errors.Is(err, biz.ErrQueryRangeExceeded) || errors.Is(err, biz.ErrQueryPointsExceeded) ||
		errors.Is(err, biz.ErrCoverageIncomplete) || w.Attempts >= 11
}

func (c Compute) process(ctx context.Context, w Window) error {
	if w.Sealed {
		return c.publish(ctx, w)
	}
	ids, next, err := selectDevices(ctx, c.Access, w.Plan, w.PageToken, 100)
	if err != nil {
		return err
	}
	dir, err := c.Query.Catalog.Directory(ctx, w.Plan.Grant.TenantID, w.Plan.ProductID)
	if err != nil {
		return err
	}
	fields, err := Fields(dir, w.Plan.Paths)
	if err != nil {
		return err
	}
	proofs, err := c.prove(ctx, w)
	if err != nil {
		return err
	}
	b := Batch{
		ID: idgen.New(), TenantID: w.Plan.Grant.TenantID, ProductID: w.Plan.ProductID, WindowID: w.ID,
		GenerationID: w.GenerationID,
		Devices:      ids, Paths: w.Plan.Paths, Start: w.Start, Page: w.PageCount + 1, Granularity: w.Granularity,
	}
	if len(ids) > 0 {
		b, err = c.calculate(ctx, b, fields, proofs)
		if err != nil {
			return err
		}
	}
	if !c.Internal.includes(w.Plan.Grant.TenantID) {
		return errPaused
	}
	return c.Windows.CommitBatch(ctx, w, b, next, proofs)
}

func (c Compute) prove(ctx context.Context, w Window) ([]coverage.Snapshot, error) {
	proofs := make([]coverage.Snapshot, len(w.Plan.Paths))
	for i, path := range w.Plan.Paths {
		p, err := analytics.ResolveProof(ctx, c.Query, c.Proofs, w.Request(path), c.Query.Clock.Now())
		if err != nil {
			return nil, err
		}
		proofs[i] = p
	}
	if len(w.Proof) > 0 && (len(w.Proof) != 32 || [32]byte(w.Proof) != ProofDigest(proofs)) {
		return nil, biz.ErrIngestPending
	}
	return proofs, nil
}

func (c Compute) publish(ctx context.Context, w Window) error {
	roster, ready, err := c.Windows.Manifest(ctx, w)
	if err != nil || !ready {
		return err
	}
	proofs, err := c.prove(ctx, w)
	if err != nil {
		return err
	}
	if err := authorize(ctx, c.Access, w.Plan); err != nil {
		return err
	}
	if !c.Internal.includes(w.Plan.Grant.TenantID) {
		return errPaused
	}
	if err := c.Windows.Publish(ctx, w, roster, proofs); err != nil {
		return err
	}
	if c.Observe != nil {
		result := "published"
		if w.RepairSeq > 0 {
			result = "repaired"
		}
		c.Observe(ctx, w.Granularity, result, c.Query.Clock.Since(w.FireAt))
	}
	return nil
}

func (c Compute) calculate(ctx context.Context, b Batch, fields []schema.Field,
	proofs []coverage.Snapshot,
) (Batch, error) {
	metrics := make([]analytics.Metric, b.Rows())
	st := analytics.Stream{
		Store: c.Raw, Executor: c.Query.Executor, Limit: analytics.MaxScanned,
		Now: c.Query.Clock.Now(),
	}
	for i, col := range fields {
		r := query.AggregateRead{
			TenantID: b.TenantID, ProductID: b.ProductID, Column: col, DeviceIDs: b.Devices, Windows: 1,
			Range:    query.Range{Start: b.Start, End: b.Start.Add(Step(b.Granularity))},
			Interval: Step(b.Granularity),
		}
		groups, err := c.load(ctx, r, proofs[i].Databases)
		if err != nil {
			return Batch{}, err
		}
		for j, id := range b.Devices {
			m, err := c.merge(ctx, st, r, proofs[i].Databases, id, groups[id])
			if err != nil {
				return Batch{}, err
			}
			metrics[j*len(fields)+i] = m
		}
	}
	if err := b.Check(fields, metrics); err != nil {
		return Batch{}, err
	}
	if !c.Internal.includes(b.TenantID) {
		return Batch{}, errPaused
	}
	return c.Stage.Put(ctx, b, metrics)
}

func (c Compute) load(ctx context.Context, r query.AggregateRead,
	dbs []route.Database,
) (map[uuid.UUID][]analytics.Metric, error) {
	groups := make(map[uuid.UUID][]analytics.Metric, len(r.DeviceIDs))
	errs := c.Query.Executor.Run(ctx, r.TenantID, 1, func(ctx context.Context, _ int, p query.Pending) error {
		for _, database := range dbs {
			r.Database = database
			buckets, err := c.Raw.RollupRaw(ctx, r, p)
			if err != nil {
				return err
			}
			seen := make(map[uuid.UUID]bool, len(r.DeviceIDs))
			for i := range buckets {
				b := &buckets[i]
				if b.TS != r.Start.UnixMilli() || seen[b.DeviceID] || !slices.Contains(r.DeviceIDs, b.DeviceID) {
					return ErrIntegrity
				}
				seen[b.DeviceID] = true
				m := analytics.Metric{
					Count: b.Count, Min: b.Min, Max: b.Max, First: b.First, Last: b.Last,
					FirstTS: b.FirstTS, LastTS: b.LastTS, Sum: b.Sum,
				}
				if !ValidMetric(m, r.Column.Type, r.Start, r.End) {
					return ErrIntegrity
				}
				groups[b.DeviceID] = append(groups[b.DeviceID], m)
			}
		}
		return nil
	})
	return groups, query.FirstError(errs)
}

func (c Compute) merge(ctx context.Context, st analytics.Stream, r query.AggregateRead, dbs []route.Database,
	id uuid.UUID, parts []analytics.Metric,
) (analytics.Metric, error) {
	slices.SortFunc(parts, func(a, b analytics.Metric) int { return cmp.Compare(a.FirstTS, b.FirstTS) })
	var out analytics.Metric
	for _, part := range parts {
		if out.Count > 0 && out.LastTS >= part.FirstTS {
			if c.Fallback != nil {
				c.Fallback(ctx, "overlap")
			}
			read := analytics.DeviceRead(r.TenantID, query.Target{ProductID: r.ProductID, DeviceID: id},
				r.Range, r.Column)
			return mergeSamples(ctx, st, read, dbs, parts)
		}
		if err := out.Append(part); err != nil {
			return analytics.Metric{}, err
		}
	}
	return out, nil
}

// 先将重叠库缩到单设备单列，再按物理候选数估算半开时间片。观察分布不均时缩短当前片，
// 仅完整读完并按路由去重的片能并入结果。所有片共用原页的截止时间和查询池名额。
func mergeSamples(ctx context.Context, st analytics.Stream, r analytics.SampleRead, dbs []route.Database,
	parts []analytics.Metric,
) (analytics.Metric, error) {
	var total, minimum int64
	for _, m := range parts {
		total += m.Count
		minimum = max(minimum, m.Count)
	}
	if st.Limit <= 0 || total <= 0 {
		return analytics.Metric{}, ErrIntegrity
	}
	end := r.End
	pieces := 1 + (total-1)/int64(st.Limit)
	target := max(time.Millisecond, (end.Sub(r.Start) / time.Duration(pieces)).Truncate(time.Millisecond))
	width := target
	var exact analytics.Metric
	for r.Start.Before(end) {
		r.End = r.Start.Add(width)
		if r.End.After(end) {
			r.End = end
		}
		st.Used = 0
		var piece analytics.Metric
		err := st.Walk(ctx, r, dbs, func(sample analytics.Sample) error {
			return piece.Add(sample.TS.UnixMilli(), sample.Value)
		})
		if errors.Is(err, biz.ErrQueryPointsExceeded) && r.End.Sub(r.Start) > time.Millisecond {
			width = (r.End.Sub(r.Start) / 2).Truncate(time.Millisecond)
			continue
		}
		if err != nil {
			return analytics.Metric{}, err
		}
		if err := exact.Append(piece); err != nil {
			return analytics.Metric{}, err
		}
		r.Start = r.End
		width = min(2*width, target)
	}
	// 每库同一列在同一毫秒至多一条，跨库归并不能少于任一库已证实的计数。
	if exact.Count < minimum {
		return analytics.Metric{}, ErrIntegrity
	}
	return exact, nil
}
