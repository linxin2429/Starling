package ruleagg

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type scanner struct {
	svc              *Service
	lease            *Lease
	state            State
	base             MirrorRead
	positions        map[uuid.UUID]int
	stop             time.Time
	statements, rows int
}

func (s *scanner) budget() bool {
	return s.statements < MaxStatements && s.rows < MaxRows && s.svc.Query.Clock.Now().Before(s.stop)
}

func (s *scanner) prepare(ctx context.Context) error {
	ids := s.base.Devices
	totals := make([][]int64, len(s.lease.Proof.Databases))
	for i, db := range s.lease.Proof.Databases {
		if !s.budget() {
			return pending()
		}
		r := s.base
		r.Database = db
		s.statements++
		var counts map[uuid.UUID]int64
		err := query.FirstError(s.svc.Query.Executor.Run(ctx, r.TenantID, 1,
			func(ctx context.Context, _ int, p query.Pending) error {
				var err error
				counts, err = s.svc.Store.Counts(ctx, r, p)
				return err
			}))
		if err != nil {
			return err
		}
		totals[i] = make([]int64, len(ids))
		for id, n := range counts {
			j, ok := s.positions[id]
			if !ok || n < 0 {
				return biz.ErrCoverageIncomplete
			}
			totals[i][j] = n
		}
	}
	plan, err := NewPlan(totals, len(ids))
	if err != nil {
		return err
	}
	plan.Part = s.lease.Part
	s.lease.Plan = plan
	s.state = State{Metrics: make([]analytics.Metric, len(ids))}
	return s.svc.Ledger.Prepare(ctx, s.lease)
}

type source struct {
	rows []Candidate
	left int64
}

func order(a, b query.Cursor) int {
	if c := a.TS.Compare(b.TS); c != 0 {
		return c
	}
	return bytes.Compare(a.MID[:], b.MID[:])
}

func validRow(x Candidate, r *MirrorRead, prev query.Cursor) bool {
	return x.MID != uuid.Nil && !x.Received.IsZero() && !x.TS.Before(r.Start) && x.TS.Before(r.End) &&
		order(x.Cursor, prev) > 0 && x.Partition >= 0 && x.Partition < int64(len(r.Upper)) && x.Sequence > 0 &&
		x.Sequence <= r.Upper[x.Partition] && analytics.Numeric(x.Value)
}

func (s *scanner) fetch(ctx context.Context, index int, src *source) error {
	if !s.budget() {
		return pending()
	}
	plan := &s.lease.Plan
	lo, hi := plan.bounds(plan.Group)
	r := s.base
	r.Devices = r.Devices[lo:hi]
	r.Database = s.lease.Proof.Databases[index]
	r.After = plan.Cursors[index]
	r.Limit = min(1000, int(src.left), MaxRows-s.rows)
	s.statements++
	err := query.FirstError(s.svc.Query.Executor.Run(ctx, r.TenantID, 1,
		func(ctx context.Context, _ int, p query.Pending) error {
			var err error
			src.rows, err = s.svc.Store.Candidates(ctx, r, p)
			return err
		}))
	if err != nil {
		return err
	}
	s.rows += len(src.rows)
	if len(src.rows) != r.Limit {
		return biz.ErrCoverageIncomplete
	}
	prev := r.After
	for _, x := range src.rows {
		i, ok := s.positions[x.DeviceID]
		if !ok || i < lo || i >= hi || !validRow(x, &r, prev) {
			return biz.ErrCoverageIncomplete
		}
		prev = x.Cursor
	}
	return nil
}

func same(a, b Candidate) bool {
	return a.DeviceID == b.DeviceID && a.Value == b.Value && a.Received.Equal(b.Received) &&
		a.Partition == b.Partition && a.Sequence == b.Sequence
}

// head 先补齐尚未耗尽的库，再选全局最小键。不能只消费其中一个副本。
func (s *scanner) head(ctx context.Context, sources []source) (Candidate, int, error) {
	var x Candidate
	n := 0
	for i := range sources {
		src := &sources[i]
		if src.left == 0 {
			continue
		}
		if len(src.rows) == 0 {
			if err := s.fetch(ctx, i, src); err != nil {
				return Candidate{}, 0, err
			}
		}
		row := src.rows[0]
		switch {
		case n == 0 || order(row.Cursor, x.Cursor) < 0:
			x, n = row, 1
		case order(row.Cursor, x.Cursor) == 0:
			if !same(row, x) {
				return Candidate{}, 0, biz.ErrCoverageIncomplete
			}
			n++
		}
	}
	return x, n, nil
}

func (s *scanner) consume(src []source, x Candidate) error {
	plan := &s.lease.Plan
	idx := s.positions[x.DeviceID]
	for i := range src {
		in := &src[i]
		if in.left == 0 || order(in.rows[0].Cursor, x.Cursor) != 0 {
			continue
		}
		if plan.Left[i][idx] <= 0 {
			return biz.ErrCoverageIncomplete
		}
		plan.Left[i][idx]--
		plan.Cursors[i] = x.Cursor
		in.left--
		in.rows = in.rows[1:]
	}
	return s.state.put(idx, x)
}

func (s *scanner) group(ctx context.Context) (bool, error) {
	p := &s.lease.Plan
	lo, hi := p.bounds(p.Group)
	sources := make([]source, len(p.Counts))
	for i := range sources {
		sources[i].left = sum(p.Left[i][lo:hi])
	}
	part := 0
	for {
		x, n, err := s.head(ctx, sources)
		if err != nil {
			return false, err
		}
		if n == 0 {
			break
		}
		if part+n > MaxPart {
			p.Part++
			part = 0
		}
		if err := s.consume(sources, x); err != nil {
			return false, err
		}
		part += n
	}
	if err := s.state.flush(); err != nil {
		return false, err
	}
	for i := range sources {
		if sum(p.Left[i][lo:hi]) != 0 {
			return false, biz.ErrCoverageIncomplete
		}
	}
	p.Group++
	clear(p.Cursors)
	return p.Group == len(p.Groups), nil
}

func (s *scanner) scan(ctx context.Context) (bool, error) {
	for {
		done, err := s.group(ctx)
		if errors.Is(err, biz.ErrIngestPending) {
			break
		}
		if err != nil {
			return false, err
		}
		if done {
			return true, nil
		}
		if !s.budget() {
			break
		}
	}
	s.lease.Plan.Part++
	return false, nil
}

func (s *scanner) resume(ctx context.Context) error {
	l := s.lease
	if l.Ref.AttemptID == uuid.Nil || !l.Plan.valid(len(l.Proof.Databases), len(s.base.Devices)) {
		return s.prepare(ctx)
	}
	digest, err := l.progress()
	if err != nil {
		return err
	}
	state, err := s.svc.Stage.Get(ctx, l.Ref, digest)
	if errors.Is(err, ErrMissing) {
		s.observe(ctx, "recomputed")
		return s.prepare(ctx)
	}
	if err != nil {
		return err
	}
	if len(state.Metrics) != len(s.base.Devices) || l.Plan.Part != l.Part {
		return biz.ErrUnavailable
	}
	for i := range state.Winners {
		if i < 0 || i >= len(state.Metrics) {
			return biz.ErrUnavailable
		}
	}
	s.state = state
	return nil
}
