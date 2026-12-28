package analytics

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Service 复用普通查询的设备访问、路径解析和并发名额。
type Service struct {
	Query   *query.Service
	Source  schema.Source
	Proofs  Proofs
	Store   Samples
	Scanned func(context.Context, string, int64)
}

// ValidateRange 校验整个历史窗口，排除未来、非毫秒和过长的范围。
func ValidateRange(r query.Range, now time.Time, maximum time.Duration) error {
	if r.Start.IsZero() || !r.Start.Before(r.End) || r.End.After(now) || r.End.Sub(r.Start) > maximum ||
		r.Start.Nanosecond()%1e6 != 0 || r.End.Nanosecond()%1e6 != 0 {
		return invalid("时间范围不在允许的毫秒边界内")
	}
	return nil
}

// ValidateKeys 验证服务层已解析的标识不重不漏。
func ValidateKeys[T comparable](ids []T, limit int) error {
	if len(ids) < 1 || len(ids) > limit {
		return invalid("选择器数量超界")
	}
	seen := make(map[T]struct{}, len(ids))
	var zero T
	for _, id := range ids {
		if _, ok := seen[id]; ok || id == zero {
			return invalid("选择器存在空值或重复项")
		}
		seen[id] = struct{}{}
	}
	return nil
}

func (s *Service) stream(now time.Time) *Stream {
	return &Stream{Store: s.Store, Executor: s.Query.Executor, Limit: MaxScanned, Now: now}
}

func (s *Service) record(ctx context.Context, kind string, st *Stream) {
	if s.Scanned != nil {
		s.Scanned(ctx, kind, int64(st.Used))
	}
}

var errChanged = errors.New("完整性修订已经变化")

type guard struct {
	req   coverage.Request
	proof coverage.Snapshot
}

func (g guard) verify(ctx context.Context, p Proofs) error {
	snapshot, err := p.Coverage(ctx, g.req)
	if err != nil {
		return err
	}
	if g.req.Start.Before(snapshot.CompleteFrom) {
		return biz.ErrCoverageIncomplete
	}
	if !SameProof(g.proof, snapshot) {
		return errChanged
	}
	return nil
}

func (s *Service) guard(ctx context.Context, req coverage.Request, now time.Time) (guard, error) {
	snapshot, err := ResolveProof(ctx, s.Query, s.Proofs, req, now)
	if err != nil {
		return guard{}, err
	}
	return guard{req: req, proof: snapshot}, nil
}

// 左右锚点同样纳入完整性核验，不能跨越开放缺口。
func (g *guard) expand(ctx context.Context, p Proofs, from, to time.Time) error {
	if !from.Before(g.req.Start) && !to.After(g.req.End) {
		return nil
	}
	g.req.Start, g.req.End = from, to
	return g.verify(ctx, p)
}

func (s *Service) model(ctx context.Context, a query.Actor, device query.Device) (*tsl.Model, int64, error) {
	key := schema.Key{TenantID: a.TenantID, ProductID: device.ProductID}
	storage, err := s.Source.Resolve(ctx, key)
	if err != nil || storage == nil || storage.Version <= 0 {
		return nil, 0, biz.ErrUnavailable.WithCause(err)
	}
	m, err := s.Source.Model(ctx, key, storage.Version)
	if err != nil || m == nil {
		return nil, 0, biz.ErrUnavailable.WithCause(err)
	}
	return m, storage.Version, nil
}

func hasEvent(m *tsl.Model, id string) bool {
	events := m.Events
	if module, name, ok := strings.Cut(id, ":"); ok {
		i := slices.IndexFunc(m.Modules, func(mod tsl.Module) bool { return mod.Identifier == module })
		if i < 0 {
			return false
		}
		id, events = name, m.Modules[i].Events
	}
	return slices.ContainsFunc(events, func(e tsl.Event) bool { return id == e.Identifier })
}

func stateType(m *tsl.Model, path string) (tsl.DataType, error) {
	props := m.Properties
	if mod, name, ok := strings.Cut(path, ":"); ok {
		i := slices.IndexFunc(m.Modules, func(x tsl.Module) bool { return mod == x.Identifier })
		if i < 0 {
			return tsl.DataType{}, biz.ErrPropertyNotFound
		}
		props, path = m.Modules[i].Properties, name
	}
	prop, field, nested := strings.Cut(path, ".")
	i := slices.IndexFunc(props, func(p tsl.Property) bool { return p.Identifier == prop })
	if i < 0 {
		return tsl.DataType{}, biz.ErrPropertyNotFound
	}
	dt := props[i].DataType
	if !nested {
		return dt, nil
	}
	if dt.Struct != nil {
		for _, x := range dt.Struct.Fields {
			if x.Identifier == field {
				return x.DataType, nil
			}
		}
	}
	return tsl.DataType{}, biz.ErrPropertyNotFound
}

func validateRunValues(m *tsl.Model, path string, col schema.Field, values []string) (map[any]bool, error) {
	running, err := runningSet(col.Type, values)
	if err != nil || len(values) == 0 {
		return running, err
	}
	dt, err := stateType(m, path)
	if err != nil {
		return nil, err
	}
	if dt.Type != col.Type {
		return nil, biz.ErrCoverageIncomplete
	}
	property := tsl.Property{Identifier: "value", Name: "值", AccessMode: tsl.ReadWrite, DataType: dt}
	validator, err := tsl.Compile(&tsl.Model{Properties: []tsl.Property{property}})
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	for _, v := range values {
		if _, err := validator.Property("value", []byte(v)); err != nil {
			return nil, invalid("运行值与物模型约束不符")
		}
	}
	return running, nil
}
