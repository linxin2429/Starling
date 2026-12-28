package analytics

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// MaxScanned 为交互分析允许的累计物理行数，含重复项及外侧锚点。
const MaxScanned = 200000

// Proofs 仅读取由 writer 维护的完整性证据。
type Proofs interface {
	Coverage(ctx context.Context, req coverage.Request) (coverage.Snapshot, error)
}

// Samples 每次只读同一个设备、一个原始列或一种流水。读取异常不得转换成空页。
type Samples interface {
	Samples(ctx context.Context, r SampleRead, report query.Pending) ([]Sample, error)
}

// SampleRead 通过已解析列及可信的查询键构造数据库查询。
type SampleRead struct {
	query.Origin
	query.Page
	Source                string
	Field                 schema.Field
	StartEvent, StopEvent string
}

// Sample 是单个非空原始观测或按时间和 mid 排序的状态与配对事件。
type Sample struct {
	query.Cursor
	Value       any
	Epoch, Rank int64
}

func (s Sample) observation() observation {
	return observation{ts: s.TS.UnixMilli(), value: s.Value, epoch: s.Epoch, rank: s.Rank}
}

// Stream 在多库归并中每库只持有一页。Used 包含看过但未被采用的行。
type Stream struct {
	Store    Samples
	Executor *query.Executor
	Used     int
	Limit    int
	Now      time.Time
}

type page struct {
	read SampleRead
	rows []Sample
	done bool
}

func compare(x, y query.Cursor) int {
	if c := x.TS.Compare(y.TS); c != 0 {
		return c
	}
	return bytes.Compare(x.MID[:], y.MID[:])
}

func (s *Stream) fetch(ctx context.Context, p *page) error {
	r := p.read
	r.Limit = min(r.Limit, s.Limit-s.Used+1)
	if r.Limit <= 0 {
		return biz.ErrQueryPointsExceeded
	}
	err := query.FirstError(s.Executor.Run(ctx, r.TenantID, 1,
		func(ctx context.Context, _ int, track query.Pending) error {
			rows, err := s.Store.Samples(ctx, r, track)
			p.rows = rows
			return err
		}))
	if err != nil {
		return err
	}
	if len(p.rows) > r.Limit {
		return biz.ErrUnavailable
	}
	s.Used += len(p.rows)
	if s.Used > s.Limit {
		return biz.ErrQueryPointsExceeded
	}
	for _, row := range p.rows {
		if row.Value == nil || row.TS.Before(r.Start) || !row.TS.Before(r.End) ||
			!p.read.After.TS.IsZero() && compare(row.Cursor, p.read.After) <= 0 {
			return biz.ErrUnavailable
		}
		p.read.After = row.Cursor
	}
	p.done = len(p.rows) < r.Limit
	return nil
}

func (s *Stream) pages(read SampleRead, dbs []route.Database) []page {
	out := make([]page, 0, len(dbs))
	for _, db := range dbs {
		r := read
		r.Database = db
		if from := db.Since(s.Now); r.Start.Before(from) {
			r.Start = from
		}
		if r.Start.Before(r.End) {
			out = append(out, page{read: r})
		}
	}
	return out
}

// Anchor 只在每库查找区间内最近的一点，等时间优先使用路由顺序更晚的库。
func (s *Stream) Anchor(ctx context.Context, r SampleRead, dbs []route.Database, ascending bool) (Sample, error) {
	r.Limit, r.Ascending = 1, ascending
	var best Sample
	pages := s.pages(r, dbs)
	for i := range pages {
		p := &pages[i]
		if err := s.fetch(ctx, p); err != nil {
			return Sample{}, err
		}
		if len(p.rows) == 0 {
			continue
		}
		x := p.rows[0]
		if best.Value == nil || x.TS.Equal(best.TS) || x.TS.Before(best.TS) == ascending {
			best = x
		}
	}
	return best, nil
}

// Walk 依次输出归并后的各点。同一主键取更新路由中的非空点。必须先补齐各库的下一页才比较。
func (s *Stream) Walk(ctx context.Context, r SampleRead, dbs []route.Database, emit func(Sample) error) error {
	r.Limit, r.Ascending = 1000, true
	pages := s.pages(r, dbs)
	for {
		best, err := s.head(ctx, pages)
		if err != nil {
			return err
		}
		if best.Value == nil {
			return nil
		}
		for i := range pages {
			p := &pages[i]
			if len(p.rows) > 0 && compare(p.rows[0].Cursor, best.Cursor) == 0 {
				p.rows = p.rows[1:]
			}
		}
		if err := emit(best); err != nil {
			return err
		}
	}
}

// SameProof 核对路由、模型、写代和连接前缀。下界随保留期自然推进，由 Coverage 核验请求仍在界内。
func SameProof(a, b coverage.Snapshot) bool {
	return a.Revision == b.Revision && a.RouteRevision == b.RouteRevision && a.Epoch == b.Epoch &&
		a.ModelVersion == b.ModelVersion && a.RepairSeq == b.RepairSeq && a.Prefix.Revision == b.Prefix.Revision &&
		slices.Equal(a.Databases, b.Databases)
}

// ResolveProof 重新计算当前租户的可用时间下界，禁止使用调用者提供的库名。
func ResolveProof(ctx context.Context, q *query.Service, src Proofs, req coverage.Request,
	now time.Time,
) (coverage.Snapshot, error) {
	dbs, err := q.Databases(ctx, req.TenantID, false)
	if err != nil {
		return coverage.Snapshot{}, err
	}
	if req.Start.Before(query.Earliest(dbs, now)) {
		return coverage.Snapshot{}, biz.ErrQueryRangeExceeded
	}
	proof, err := src.Coverage(ctx, req)
	if err != nil {
		return coverage.Snapshot{}, err
	}
	if len(proof.Databases) == 0 || req.Selection != nil && !slices.Equal(dbs, proof.Databases) {
		return coverage.Snapshot{}, biz.ErrUnavailable
	}
	if proof.CompleteFrom.IsZero() || req.Start.Before(proof.CompleteFrom) {
		return coverage.Snapshot{}, biz.ErrCoverageIncomplete
	}
	return proof, nil
}

// DeviceRead 为已验证的设备及列构造无游标查询。
func DeviceRead(tenant uuid.UUID, d query.Target, r query.Range, col schema.Field) SampleRead {
	return SampleRead{
		Origin: query.Origin{TenantID: tenant, Target: d}, Source: coverage.Raw,
		Page: query.Page{Range: r}, Field: col,
	}
}

func (s *Stream) head(ctx context.Context, pages []page) (Sample, error) {
	var best Sample
	for i := range pages {
		p := &pages[i]
		if len(p.rows) == 0 && !p.done {
			if err := s.fetch(ctx, p); err != nil {
				return Sample{}, err
			}
		}
		if len(p.rows) > 0 && (best.Value == nil || compare(p.rows[0].Cursor, best.Cursor) <= 0) {
			best = p.rows[0]
		}
	}
	return best, nil
}
