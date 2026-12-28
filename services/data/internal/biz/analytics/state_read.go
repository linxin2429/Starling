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

// StateRequest 的 Actor 已通过本次授权复核，设备仍须按相同范围在 device 主库中确认。
type StateRequest struct {
	Actor    query.Actor
	DeviceID uuid.UUID
	StateParams
}

type statePlan struct {
	params  StateParams
	req     coverage.Request
	read    SampleRead
	running map[any]bool
}

// Analyze 统一按有效观测的时效分段，读取期间完整性版本变化最多重算一次。
func (s *Service) Analyze(ctx context.Context, r StateRequest) (States, error) {
	now := s.Query.Clock.Now().UTC().Truncate(time.Millisecond)
	if err := ValidateRange(r.Range, now, 31*24*time.Hour); err != nil {
		return States{}, err
	}
	if err := r.validate(); err != nil {
		return States{}, err
	}
	devices, err := s.Query.Visibility.Current(ctx, r.Actor, []uuid.UUID{r.DeviceID}, uuid.Nil)
	if err != nil {
		return States{}, err
	}
	plan, err := s.plan(ctx, r.Actor, devices[0], r.StateParams)
	if err != nil {
		return States{}, err
	}
	st := s.stream(now)
	defer s.record(ctx, "state", st)
	for range 2 {
		out, err := s.analyze(ctx, plan, st)
		if !errors.Is(err, errChanged) {
			return out, err
		}
	}
	return States{}, biz.ErrUnavailable
}

func (s *Service) plan(ctx context.Context, a query.Actor, d query.Device, p StateParams) (statePlan, error) {
	plan := statePlan{
		params: p, req: coverage.Request{
			TenantID: a.TenantID, DeviceID: d.DeviceID, ProductID: d.ProductID, Source: p.source(), Path: p.Path,
			Start: p.Start, End: p.End, CreatedAt: d.CreatedAt,
		},
		read: DeviceRead(a.TenantID, d.Target, p.Range, schema.Field{}),
	}
	plan.read.Source = p.source()
	if p.Connectivity {
		return plan, nil
	}
	model, version, err := s.model(ctx, a, d)
	if err != nil {
		return statePlan{}, err
	}
	if p.source() == coverage.Event {
		if !hasEvent(model, p.StartEvent) || !hasEvent(model, p.StopEvent) {
			return statePlan{}, invalid("配对事件不在物模型中")
		}
		plan.read.StartEvent, plan.read.StopEvent = p.StartEvent, p.StopEvent
		plan.running = map[any]bool{true: true}
		return plan, nil
	}
	dir, err := s.Query.Catalog.Directory(ctx, a.TenantID, d.ProductID)
	if err != nil {
		return statePlan{}, err
	}
	plan.read.Field, err = query.ResolveColumn(dir, p.Path, []query.Function{query.First}, query.None)
	if err != nil {
		return statePlan{}, err
	}
	plan.req.ModelVersion = version
	plan.running, err = validateRunValues(model, p.Path, plan.read.Field, p.Running)
	return plan, err
}

func (s *Service) analyze(ctx context.Context, plan statePlan, st *Stream) (States, error) {
	g, err := s.guard(ctx, plan.req, st.Now)
	if err != nil {
		return States{}, err
	}
	p := plan.params
	from := later(p.Start.Add(-p.Gap), g.proof.CompleteFrom)
	b := newStates(p, plan.running)
	read := plan.read
	if p.Connectivity {
		prefix := g.proof.Prefix
		b.out.Prefix = &prefix
		if !prefix.Verified {
			if err := g.verify(ctx, s.Proofs); err != nil {
				return States{}, err
			}
			return b.finish()
		}
		if err := b.seed(prefix); err != nil {
			return States{}, err
		}
		from = prefix.CutAt
	}
	b.out.LookbackClipped = from.After(p.Start.Add(-p.Gap))
	if err := g.expand(ctx, s.Proofs, from, p.End); err != nil {
		return States{}, err
	}
	if read.Source == coverage.Raw && from.Before(p.Start) {
		r := read
		r.Start, r.End = from, p.Start
		prev, err := st.Anchor(ctx, r, g.proof.Databases, false)
		if err != nil {
			return States{}, err
		}
		if prev.Value != nil {
			b.prev = prev.observation()
		}
	} else {
		read.Start = from
	}
	if err := st.walkStates(ctx, read, g.proof, b.add); err != nil {
		return States{}, err
	}
	if err := g.verify(ctx, s.Proofs); err != nil {
		return States{}, err
	}
	return b.finish()
}

func (b *stateBuilder) seed(p coverage.Prefix) error {
	if p.CutAt.IsZero() || p.CutAt.UnixMilli() > b.start {
		return biz.ErrCoverageIncomplete
	}
	if p.Epoch == 0 && p.Rank == 0 && p.EffectiveAt.IsZero() {
		return nil
	}
	if p.Epoch <= 0 || p.Rank < 1 || p.Rank > 3 || p.EffectiveAt.IsZero() || !p.EffectiveAt.Before(p.CutAt) {
		return biz.ErrCoverageIncomplete
	}
	names := [...]string{"", "ONLINE", "SLEEP", "OFFLINE"}
	b.prev = observation{ts: p.EffectiveAt.UnixMilli(), value: names[p.Rank], epoch: p.Epoch, rank: p.Rank}
	return nil
}

func (s *Stream) walkStates(ctx context.Context, r SampleRead, p coverage.Snapshot, add func(observation) error) error {
	var winner observation
	err := s.Walk(ctx, r, p.Databases, func(x Sample) error {
		o := x.observation()
		if winner.value != nil && o.ts != winner.ts {
			if err := add(winner); err != nil {
				return err
			}
			winner = observation{}
		}
		if winner.value == nil || o.newer(winner) || r.Source == coverage.Event && o.value == false {
			winner = o
		}
		return nil
	})
	if err != nil || winner.value == nil {
		return err
	}
	return add(winner)
}

// FoldPrefix 把截点前的新观测折入连接基线；等代次重复消息不延长有效时间。
func (s *Stream) FoldPrefix(ctx context.Context, r SampleRead, snapshot coverage.Snapshot) (coverage.Prefix, error) {
	prefix := snapshot.Prefix
	if !prefix.Verified || !r.Start.Equal(prefix.CutAt) || !r.End.After(r.Start) || r.Source != coverage.Status {
		return coverage.Prefix{}, biz.ErrCoverageIncomplete
	}
	err := s.walkStates(ctx, r, snapshot, func(o observation) error {
		if o.newer(observation{epoch: prefix.Epoch, rank: prefix.Rank}) {
			prefix.Epoch, prefix.Rank, prefix.EffectiveAt = o.epoch, o.rank, time.UnixMilli(o.ts).UTC()
		}
		return nil
	})
	if err != nil {
		return coverage.Prefix{}, err
	}
	prefix.CutAt = r.End
	return prefix, nil
}

// ValidateState 复用状态查询的来源、物模型和运行集合校验，供导出在任务入队前验证。
func (s *Service) ValidateState(ctx context.Context, actor query.Actor, target query.Target, p StateParams) error {
	if err := p.validate(); err != nil {
		return err
	}
	_, err := s.plan(ctx, actor, query.Device{Target: target}, p)
	return err
}
