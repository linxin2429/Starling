package inspection

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// FoldDevices 是单个滚动批次最多涉及的设备数。
const FoldDevices = 100

// FoldState 持久化归并后最后一个完整复合键和获胜观察。修订变化时必须从旧截点重算。
type FoldState struct {
	Seed                                    bool
	After                                   query.Cursor
	Next                                    coverage.Prefix
	SourceEpoch                             uuid.UUID
	Revision, RouteRevision, StatusRevision int64
}

// FoldRow 是一条已发布的旧边界，不能以设备当前连接记录代替遗漏的历史。
type FoldRow struct {
	query.Target
	CutAt time.Time
	State FoldState
}

// FoldCommit 把本批次读前的来源证据交给主库，同一事务内复核后才允许推进。
type FoldCommit struct {
	Batch    Baseline
	Request  coverage.Request
	Proof    coverage.Snapshot
	State    FoldState
	Complete bool
}

// Baselines 分页选择需要折叠的设备，保存部分结果或条件替换整条基线。
type Baselines interface {
	Seeds
	analytics.Proofs
	FoldPage(context.Context, Baseline) ([]FoldRow, error)
	CommitFold(context.Context, FoldCommit) error
	FinishFold(context.Context, Baseline, uuid.UUID, bool) error
}

// Maintenance 为每个租户分配单独的读预算。单页处理不超过 100 台、20 万物理行。
type Maintenance struct {
	Store    Baselines
	Devices  Devices
	Samples  analytics.Samples
	Executor *query.Executor
	Invalid  func(context.Context, string)
}

// Step 在静止期按完整一批采集，在正常运行期按页续算。
func (m Maintenance) Step(ctx context.Context, tenant uuid.UUID, now time.Time) (bool, error) {
	b, err := m.Store.ClaimBaseline(ctx, tenant)
	if err != nil || b.BatchID == uuid.Nil {
		return false, err
	}
	if b.FinishedAt.IsZero() {
		if err := CollectSeeds(ctx, m.Store, m.Devices, b); err != nil {
			if errors.Is(err, biz.ErrCoverageIncomplete) {
				m.Invalid(ctx, "missing")
			}
			return false, err
		}
		return false, nil
	}
	rows, err := m.Store.FoldPage(ctx, b)
	if err != nil {
		return false, err
	}
	if len(rows) > FoldDevices {
		return false, biz.ErrCoverageIncomplete
	}
	st := analytics.Stream{Store: m.Samples, Executor: m.Executor, Limit: analytics.MaxScanned, Now: now}
	after := b.FoldAfter
	for i := range rows {
		complete, foldErr := m.fold(ctx, b, rows[i], &st)
		if foldErr != nil {
			return false, foldErr
		}
		if !complete {
			return true, m.Store.FinishFold(ctx, b, after, false)
		}
		after = rows[i].DeviceID
	}
	done := len(rows) < FoldDevices
	if done {
		// 把切换后新增、可能从未产生过状态事件的设备纳入保留期维护。
		if err := CollectSeeds(ctx, m.Store, m.Devices, b); err != nil {
			return false, err
		}
	}
	return !done, m.Store.FinishFold(ctx, b, after, done)
}

func (m Maintenance) fold(ctx context.Context, b Baseline, row FoldRow, st *analytics.Stream) (bool, error) {
	ctx, cancel := context.WithTimeout(query.WithWorkload(ctx, query.Rollup), 60*time.Second)
	defer cancel()
	req := coverage.Request{
		TenantID: b.TenantID, ProductID: row.ProductID, DeviceID: row.DeviceID, Source: coverage.Status,
		Start: row.CutAt, End: b.Target,
	}
	proof, err := m.Store.Coverage(ctx, req)
	if errors.Is(err, biz.ErrCoverageIncomplete) {
		m.Invalid(ctx, "expired")
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !proof.Prefix.Valid() || !proof.Prefix.CutAt.Equal(row.CutAt) {
		m.Invalid(ctx, "missing")
		return true, nil
	}
	if proof.Epoch != b.SourceEpoch || proof.RouteRevision != b.RouteRevision || len(proof.Databases) == 0 {
		return false, biz.ErrCoverageIncomplete
	}
	// 预留每库下一页，禁止为了检测溢出而实际读取预算外的一行。
	reserve := len(proof.Databases) * PageSize
	if st.Used+reserve > st.Limit {
		return false, nil
	}
	state := resumeFold(row.State, proof, b.Target)
	read := analytics.SampleRead{
		Origin: query.Origin{TenantID: b.TenantID, Target: row.Target}, Source: coverage.Status,
		Page: query.Page{Range: query.Range{Start: row.CutAt, End: b.Target}, After: state.After},
	}
	pause := errors.New("折叠批次已满")
	err = st.Walk(ctx, read, proof.Databases, func(o analytics.Sample) error {
		if err := state.observe(o); err != nil {
			return err
		}
		if st.Used+reserve > st.Limit {
			return pause
		}
		return nil
	})
	if err != nil && !errors.Is(err, pause) {
		return false, err
	}
	commit := FoldCommit{Batch: b, Request: req, Proof: proof, State: state, Complete: err == nil}
	if err = m.Store.CommitFold(ctx, commit); err != nil {
		m.Invalid(ctx, "conflict")
		return false, err
	}
	return commit.Complete, nil
}

func resumeFold(s FoldState, proof coverage.Snapshot, end time.Time) FoldState {
	if s.SourceEpoch == proof.Epoch && s.Revision == proof.Revision && s.RouteRevision == proof.RouteRevision &&
		s.StatusRevision == proof.Prefix.Revision && s.Next.Valid() && !s.Next.CutAt.After(end) &&
		!s.After.TS.Before(proof.Prefix.CutAt) && s.After.TS.Before(s.Next.CutAt) && s.After.MID != uuid.Nil {
		s.Next.CutAt = end
		return s
	}
	s = FoldState{
		SourceEpoch: proof.Epoch, Revision: proof.Revision, RouteRevision: proof.RouteRevision,
		StatusRevision: proof.Prefix.Revision, Next: proof.Prefix,
	}
	s.Next.CutAt = end
	return s
}

func (s *FoldState) observe(o analytics.Sample) error {
	if o.MID == uuid.Nil || o.Rank < 1 || o.Rank > 3 {
		return biz.ErrCoverageIncomplete
	}
	states := [...]string{"", "online", "sleep", "offline"}
	if err := s.Next.Observe(coverage.Observation{At: o.TS, Epoch: o.Epoch, State: states[o.Rank]}); err != nil {
		return err
	}
	s.After = o.Cursor
	return nil
}
