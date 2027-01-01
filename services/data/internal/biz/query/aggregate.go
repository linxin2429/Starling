package query

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// devicesPerSlot 是一个查询名额对应的聚合设备数。100 台设备折算 8 个名额，单租户每副本至多同时执行 1 条。
const devicesPerSlot = 13

func aggregateCost(devices int) int {
	return max(1, (devices+devicesPerSlot-1)/devicesPerSlot)
}

// Windows 为整个请求固定起点时的 UTC 偏移，跨夏令时仍保持等宽窗口。
type Windows struct {
	Offset      time.Duration
	First, Step int64
	Count       int
}

// PlanWindows 根据时间区间推导与 TDengine INTERVAL 相同的窗口，在查询前检查点数限制。
func PlanWindows(r AggregateRequest) (Windows, error) {
	if r.Interval < time.Second || r.Interval > 366*24*time.Hour || r.Interval%time.Second != 0 {
		return Windows{}, invalid("聚合窗口必须为 1 秒到 366 天的整秒数")
	}
	location, err := time.LoadLocation(r.TimeZone)
	if err != nil || r.TimeZone == "Local" {
		return Windows{}, invalid("无效的 IANA 时区")
	}
	if !r.Start.Before(r.End) {
		return Windows{}, invalid("时间范围无效")
	}
	_, seconds := r.Start.In(location).Zone()
	width := r.Interval.Milliseconds()
	mod := func(n int64) int64 { return (n%width + width) % width }
	offset := mod(-int64(seconds) * 1000)
	first := r.Start.UnixMilli() - mod(r.Start.UnixMilli()-offset)
	count := (r.End.Add(-time.Nanosecond).UnixMilli()-first)/width + 1
	if count > 10000 {
		return Windows{}, pointsExceeded(10000, count)
	}
	total := count * int64(len(r.DeviceIDs)) * int64(len(r.Paths)) * int64(len(r.Functions))
	if total > 50000 {
		return Windows{}, pointsExceeded(50000, total)
	}
	return Windows{Offset: time.Duration(offset) * time.Millisecond, First: first, Step: width, Count: int(count)}, nil
}

func pointsExceeded(limit, requested int64) error {
	return biz.ErrQueryPointsExceeded.WithMetadata("limit", strconv.FormatInt(limit, 10),
		"requested", strconv.FormatInt(requested, 10))
}

func numeric(t tsl.Type) bool {
	return t == tsl.TypeInt || t == tsl.TypeLong || t == tsl.TypeFloat || t == tsl.TypeDouble
}

func supported(t tsl.Type, fn Function) bool {
	switch fn {
	case Count, First, Last:
		return true
	case Minimum, Maximum:
		return numeric(t) || t == tsl.TypeDate
	case Average, Sum, TimeWeighted, Spread, Difference:
		return numeric(t)
	default:
		return false
	}
}

func unsupported(path string, fn Function) error {
	names := [...]string{"", "AVG", "MIN", "MAX", "SUM", "COUNT", "FIRST", "LAST", "TWA", "SPREAD", "DIFF"}
	if fn < Average || fn > Difference {
		return invalid("未知聚合函数")
	}
	return biz.ErrAggregationUnsupported.WithMetadata("property_path", path, "function", names[fn])
}

// ResolveColumn 仅匹配目录中的物模型路径，不能直接使用请求中的字符串作为列名。
func ResolveColumn(dir schema.Directory, path string, fns []Function, fill Fill) (schema.Field, error) {
	property, field, dot := strings.Cut(path, ".")
	p, ok := dir[property]
	if !ok || dot && field == "" || len(fns) == 0 {
		return schema.Field{}, missingProperties([]string{path})
	}
	if p.Ext != 0 || !dot && len(p.Columns) > 0 && p.Columns[0].Field != "" {
		return schema.Field{}, unsupported(path, fns[0])
	}
	for _, col := range p.Columns {
		if col.Field != field {
			continue
		}
		for _, fn := range fns {
			if !supported(col.Type, fn) {
				return schema.Field{}, unsupported(path, fn)
			}
		}
		if fill == Linear && !numeric(col.Type) {
			return schema.Field{}, biz.ErrAggregationUnsupported.WithMetadata("property_path", path, "fill", "LINEAR")
		}
		return col, nil
	}
	return schema.Field{}, missingProperties([]string{path})
}

// Aggregate 确认所有设备属于目标产品，按属性分开查询以排除未上报的 NULL 行。
func (s *Service) Aggregate(ctx context.Context, r AggregateRequest) ([]Series, error) {
	w, err := PlanWindows(r)
	if err != nil {
		return nil, err
	}
	tenant := r.Actor.TenantID
	// 一条语句扫描全部设备，读取量随设备数增长，按设备数折算名额。
	cost := aggregateCost(len(r.DeviceIDs))
	if len(r.DeviceIDs) > 0 && len(r.DeviceIDs) <= 1000 && r.ProductID != uuid.Nil {
		if err := s.Executor.CheckCapacity(ctx, tenant, cost); err != nil {
			return nil, err
		}
	}
	if _, err := s.Visibility.Resolve(ctx, r.Actor, r.DeviceIDs, r.ProductID); err != nil {
		return nil, err
	}
	dbs, err := s.Databases(ctx, tenant, false)
	if err != nil {
		return nil, err
	}
	if err := r.validate(dbs, s.Clock.Now()); err != nil {
		return nil, err
	}
	dir, err := s.Catalog.Directory(ctx, tenant, r.ProductID)
	if err != nil {
		return nil, err
	}
	jobs, err := planAggregate(r, dir, dbs, w)
	if err != nil {
		return nil, err
	}
	if err := s.checkModels(ctx, &r); err != nil {
		return nil, err
	}
	rows := make([][]Bucket, len(jobs))
	errs := s.Executor.RunCost(ctx, tenant, len(jobs), cost, func(ctx context.Context, i int, p Pending) error {
		data, err := s.Store.Aggregate(ctx, jobs[i], p)
		rows[i] = data
		return err
	})
	if err := FirstError(errs); err != nil {
		return nil, err
	}
	if err := s.checkModels(ctx, &r); err != nil {
		return nil, err
	}
	return sequences(r, w, rows, len(dbs)), nil
}

// 聚合跨多库读取时可能发生路径冻结或切换，读前与读后都要核对，不跨 TDengine 请求持锁。
func (s *Service) checkModels(ctx context.Context, r *AggregateRequest) error {
	if s.AggregateModels == nil {
		return nil
	}
	return s.AggregateModels.CheckAggregate(ctx, r.Actor.TenantID, r.ProductID, r.Paths, r.Range)
}

func planAggregate(r AggregateRequest, dir schema.Directory, dbs []route.Database, w Windows) ([]AggregateRead, error) {
	jobs := make([]AggregateRead, 0, len(r.Paths)*len(dbs))
	for _, path := range r.Paths {
		col, err := ResolveColumn(dir, path, r.Functions, r.Fill)
		if err != nil {
			return nil, err
		}
		for _, db := range dbs {
			jobs = append(jobs, AggregateRead{
				TenantID: r.Actor.TenantID, ProductID: r.ProductID, DeviceIDs: r.DeviceIDs, Database: db,
				Column: col, Functions: r.Functions, Range: r.Range,
				Interval: r.Interval, Offset: w.Offset, Windows: w.Count,
			})
		}
	}
	return jobs, nil
}

type windowKey struct {
	device uuid.UUID
	path   int
	ts     int64
}

func sequences(r AggregateRequest, w Windows, rows [][]Bucket, dbs int) []Series {
	table := make(map[windowKey]*summary)
	found := make(map[uuid.UUID]bool)
	for i, buckets := range rows {
		for j := range buckets {
			b := &buckets[j]
			if b.Count <= 0 {
				continue
			}
			k := windowKey{device: b.DeviceID, path: i / dbs, ts: b.TS}
			if table[k] == nil {
				table[k] = &summary{}
			}
			table[k].add(*b)
			found[b.DeviceID] = true
		}
	}
	out := make([]Series, 0, len(r.DeviceIDs)*len(r.Paths)*len(r.Functions))
	for _, device := range r.DeviceIDs {
		for i, path := range r.Paths {
			for _, fn := range r.Functions {
				series := Series{DeviceID: device, Path: path, Function: fn}
				if found[device] {
					series.Samples = w.samples(table, windowKey{device: device, path: i}, fn, r.Fill)
				}
				out = append(out, series)
			}
		}
	}
	return out
}
