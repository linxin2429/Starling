package export

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func (s Selection) state() analytics.StateParams {
	return analytics.StateParams{
		Range: s.Range, Gap: time.Duration(s.GapNanos), Path: s.Path, Running: s.Running,
		Connectivity: s.Connectivity, StartEvent: s.StartEvent, StopEvent: s.StopEvent,
	}
}

func (s Selection) grid() analytics.Grid {
	return analytics.Grid{
		Range: s.Range, Step: time.Duration(s.StepNanos), Gap: time.Duration(s.GapNanos),
		Mode: s.Mode,
	}
}

func (s Selection) aggregate(a query.Actor, device uuid.UUID, path string,
	fn query.Function,
) query.AggregateRequest {
	return query.AggregateRequest{
		Actor: a, ProductID: s.ProductID, DeviceIDs: []uuid.UUID{device}, Paths: []string{path},
		Functions: []query.Function{fn}, Range: s.Range, Interval: time.Duration(s.IntervalNanos),
		TimeZone: s.TimeZone, Fill: s.Fill,
	}
}

func (s Selection) rollup(a query.Actor, device uuid.UUID, path string) rollup.Request {
	return rollup.Request{
		Actor: a, ProductID: s.ProductID, Devices: []uuid.UUID{device}, Paths: []string{path},
		Granularity: s.Granularity, Range: s.Range,
	}
}

func (s Selection) validate(now time.Time) error {
	if s.Format != CSV && s.Format != XLSX || s.ProductID == uuid.Nil {
		return errorx.InvalidField("query", "需要产品和文件格式")
	}
	if err := analytics.ValidateKeys(s.Devices, 100); err != nil {
		return err
	}
	switch s.Source {
	case Rollup, Aggregate, Interpolation:
		if err := analytics.ValidateKeys(s.Paths, 10); err != nil {
			return err
		}
	case Raw:
		if err := analytics.ValidateKeys(s.Paths, 20); err != nil {
			return err
		}
	case State, Status, Event:
	default:
		return errorx.InvalidField("selector", "未知导出类型")
	}
	return s.bounds(now)
}

func (s Selection) bounds(now time.Time) error {
	switch s.Source {
	case Rollup:
		return s.rollup(query.Actor{}, s.Devices[0], s.Paths[0]).Validate(now)
	case Aggregate:
		// 聚合沿用 P2 的保留期和窗口数上限，另按导出统一契约检查毫秒精度和请求上界。
		if err := analytics.ValidateRange(s.Range, now, math.MaxInt64); err != nil {
			return err
		}
		if err := analytics.ValidateKeys(s.Functions, 10); err != nil {
			return err
		}
		if s.Fill < 0 || s.Fill > query.Linear {
			return errorx.InvalidField("fill", "未知填充方式")
		}
		_, err := query.PlanWindows(s.aggregate(query.Actor{}, s.Devices[0], s.Paths[0], s.Functions[0]))
		return err
	case State, Interpolation:
		if err := analytics.ValidateRange(s.Range, now, 31*24*time.Hour); err != nil {
			return err
		}
		if s.Source == Interpolation {
			return s.grid().Validate(1, 1)
		}
	case Event, Status, Raw:
		return analytics.ValidateRange(s.Range, now, 90*24*time.Hour)
	}
	return nil
}

func (s Selection) seriesCount() int {
	if s.Source == Aggregate {
		return len(s.Paths) * len(s.Functions)
	}
	if s.Source == State {
		return 1
	}
	return len(s.Paths)
}

// Source 仅输出经过白名单投影的字段，分页读取与整序列读取使用不同的游标语义。
type Source interface {
	Validate(context.Context, query.Actor, Selection) ([32]byte, error)
	Page(context.Context, query.Actor, Selection, Position, int, func(query.Cursor, []string) error) (bool, error)
	Series(context.Context, query.Actor, Selection, Position, int, func(int64, []string) error) error
}

// Reader 复用交互查询的存储、鉴权、完整性验证及扫描预算。
type Reader struct {
	Query     *query.Service
	Analytics *analytics.Service
	Rollups   rollup.Reader
}

// Validate 为任务绑定完整窗口、路由和所选路径的证明。不能用可逐行回查的时间范围证明历史完整。
func (r Reader) Validate(ctx context.Context, a query.Actor, s Selection) ([32]byte, error) {
	var zero [32]byte
	if err := s.validate(r.Query.Clock.Now()); err != nil {
		return zero, err
	}
	if s.Source == State {
		if err := r.Analytics.ValidateState(ctx, a, query.Target{
			DeviceID:  s.Devices[0],
			ProductID: s.ProductID,
		}, s.state()); err != nil {
			return zero, err
		}
		if s.Path != "" {
			s.Paths = []string{s.Path}
		}
	}
	var dir schema.Directory
	var mapping [32]byte
	if len(s.Paths) > 0 {
		current, err := r.Query.Catalog.Directory(ctx, a.TenantID, s.ProductID)
		if err != nil {
			return zero, err
		}
		mapping, err = s.digest(current)
		if err != nil || s.Source == Rollup {
			return mapping, err
		}
		dir = current
	}
	return r.prove(ctx, a, s, dir, mapping)
}

func (s Selection) request(tenant uuid.UUID, dir schema.Directory) coverage.Request {
	set := &coverage.Selection{Devices: s.Devices}
	req := coverage.Request{
		TenantID: tenant, ProductID: s.ProductID, Source: coverage.Raw,
		Start: s.Start, End: s.End, Selection: set,
	}
	switch {
	case s.Source == Event || s.Source == State && s.StartEvent != "":
		req.Source = coverage.Event
	case s.Source == Status || s.Source == State && s.Connectivity:
		req.Source = coverage.Status
	case s.Source == Raw:
		for _, key := range s.Paths {
			for path := range dir[key].Paths(key) {
				set.Paths = append(set.Paths, path.Path)
			}
		}
	default:
		set.Paths = s.Paths
	}
	return req
}

func (r Reader) prove(
	ctx context.Context, a query.Actor, s Selection, dir schema.Directory, mapping [32]byte,
) ([32]byte, error) {
	var zero [32]byte
	if r.Analytics == nil || r.Analytics.Proofs == nil {
		return zero, biz.ErrUnavailable
	}
	req := s.request(a.TenantID, dir)
	proof, err := analytics.ResolveProof(ctx, r.Query, r.Analytics.Proofs, req, r.Query.Clock.Now())
	if err != nil {
		return zero, err
	}
	if proof.Epoch == uuid.Nil {
		return zero, biz.ErrCoverageIncomplete
	}
	fingerprint := rollup.ProofDigest([]coverage.Snapshot{proof})
	return sha256.Sum256(append(mapping[:], fingerprint[:]...)), nil
}

func (s Selection) digest(dir schema.Directory) ([32]byte, error) {
	var zero [32]byte
	entries := make([]any, 0, len(s.Paths))
	for _, path := range s.Paths {
		key, _, _ := strings.Cut(path, ".")
		p, ok := dir[key]
		if !ok {
			return zero, biz.ErrPropertyNotFound
		}
		if s.Source == Raw {
			if key != path {
				return zero, biz.ErrPropertyNotFound
			}
			entries = append(entries, p)
			continue
		}
		fns := []query.Function{query.Sum}
		if s.Source == Aggregate {
			fns = s.Functions
		}
		if s.Source == State {
			fns = []query.Function{query.First}
		}
		field, err := query.ResolveColumn(dir, path, fns, s.Fill)
		if err != nil {
			return zero, err
		}
		entries = append(entries, field, p.CompatibleSince)
	}
	data, err := json.Marshal(entries, json.Deterministic(true))
	if err != nil {
		return zero, err
	}
	return sha256.Sum256(data), nil
}
