package ruleagg

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func (r *Request) validate(now time.Time) error {
	if r.ProductID == uuid.Nil || r.Path == "" || r.ModelVersion <= 0 ||
		r.Function < query.Average || r.Function > query.Last ||
		r.ReadID.Version() != 7 || !r.Scope.RequireCurrent {
		return errorx.InvalidField("query", "缺少聚合依据或函数无效")
	}
	if r.Start.Nanosecond() != 0 || r.End.Nanosecond() != 0 {
		return errorx.InvalidField("window", "窗口须为整秒")
	}
	if err := analytics.ValidateKeys(r.Devices, 100); err != nil {
		return err
	}
	return analytics.ValidateRange(query.Range{Start: r.Start, End: r.End}, now, 31*24*time.Hour)
}

func (s *Service) visible(ctx context.Context, r *Request) error {
	a := query.Actor{TenantID: r.TenantID, Scope: r.Scope}
	_, err := s.Query.Visibility.Current(ctx, a, r.Devices, r.ProductID)
	return err
}

func (s *Service) begin(ctx context.Context, r *Request, now time.Time) (*scanner, error) {
	if err := r.validate(now); err != nil {
		return nil, err
	}
	if err := s.visible(ctx, r); err != nil {
		return nil, err
	}
	dir, err := s.Query.Catalog.Directory(ctx, r.TenantID, r.ProductID)
	if err != nil {
		return nil, err
	}
	col, err := query.ResolveColumn(dir, r.Path, []query.Function{query.Sum}, query.None)
	if err != nil {
		return nil, err
	}
	req := coverage.Request{
		TenantID: r.TenantID, ProductID: r.ProductID, Start: r.Start, End: r.End,
		Source: coverage.Mirror, Path: r.Path, ModelVersion: r.ModelVersion,
	}
	proof, err := analytics.ResolveProof(ctx, s.Query, s.Evidence, req, now)
	if err != nil {
		return nil, err
	}
	bound, err := s.Evidence.Pin(ctx, r.Read)
	if err != nil {
		return nil, err
	}
	if bound.Epoch != proof.Epoch || bound.CheckpointID == uuid.Nil || len(bound.Uplink) == 0 {
		return nil, biz.ErrCoverageIncomplete
	}
	id, err := identity(r, req, proof, bound)
	if err != nil {
		return nil, err
	}
	lease, err := s.Ledger.Acquire(ctx, &id)
	if err != nil {
		return nil, err
	}
	stop := now.Add(3 * time.Second)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(stop.Add(time.Second)) {
		stop = deadline.Add(-min(time.Second, deadline.Sub(now)/4))
	}
	base := MirrorRead{
		TenantID: r.TenantID, ProductID: r.ProductID, Devices: r.Devices, Upper: bound.Uplink,
		Field: col, Page: query.Page{Range: query.Range{Start: r.Start, End: r.End}, Ascending: true},
	}
	positions := make(map[uuid.UUID]int, len(r.Devices))
	for i, d := range r.Devices {
		positions[d] = i
	}
	return &scanner{svc: s, lease: &lease, base: base, positions: positions, stop: stop}, nil
}

// Aggregate 仅在完成全部候选核对、权限和完整性复验后返回结果。未完成的调用不泄露部分统计。
func (s *Service) Aggregate(ctx context.Context, r Request) ([]Result, error) {
	ctx = query.WithWorkload(ctx, query.RuleAggregate)
	scan, err := s.begin(ctx, &r, s.Query.Clock.Now().UTC())
	if err != nil {
		return nil, err
	}
	if s.Scanned != nil {
		defer func() { s.Scanned(ctx, "rule_aggregate", int64(scan.rows)) }()
	}
	if err := scan.resume(ctx); err != nil {
		scan.observe(ctx, "failed")
		return nil, err
	}
	done, err := scan.scan(ctx)
	if err != nil {
		return nil, scan.failure(ctx, err)
	}
	if err := s.visible(ctx, &r); err != nil {
		return nil, err
	}
	if err := scan.commit(ctx, done); err != nil {
		return nil, err
	}
	if !done {
		return nil, pending()
	}
	return scan.state.results(&r)
}

func (s *scanner) failure(ctx context.Context, err error) error {
	if errors.Is(err, biz.ErrCoverageIncomplete) {
		l := s.lease
		q := l.Request
		g := coverage.Incident{
			TenantID: q.TenantID, ProductID: q.ProductID, IncidentID: l.ID,
			Sources: coverage.MirrorGap, Start: q.Start, End: q.End, Cause: "missing", Path: q.Path,
		}
		if e := s.svc.Evidence.RecordGap(ctx, g); e != nil {
			return e
		}
	}
	return err
}

func (s *scanner) commit(ctx context.Context, done bool) error {
	var ref Ref
	l := s.lease
	if !done {
		digest, err := l.progress()
		if err != nil {
			return err
		}
		ref = Ref{TenantID: l.Request.TenantID, ReadID: l.ReadID, AttemptID: idgen.New()}
		ref, err = s.svc.Stage.Put(ctx, ref, digest, s.state)
		if err != nil {
			return err
		}
	}
	if err := s.svc.Ledger.Save(ctx, l, ref, done); err != nil {
		return err
	}
	if l.Ref.AttemptID != uuid.Nil {
		if err := s.svc.Stage.Delete(ctx, l.Ref); err != nil {
			// 已换代的对象交由生命周期回收，禁止撤回已提交的新引用。
			s.observe(ctx, "failed")
		}
	}
	s.observe(ctx, "completed")
	return nil
}

func (s *scanner) observe(ctx context.Context, outcome string) {
	if s.svc.Observe != nil {
		s.svc.Observe(ctx, outcome)
	}
}
