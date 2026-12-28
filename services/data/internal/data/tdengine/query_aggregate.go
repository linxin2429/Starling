package tdengine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Aggregate 对单个属性路径分设备聚合。该列为空的行不参与分窗，填充由归并后的序列统一完成。
func (q Queries) Aggregate(ctx context.Context, r query.AggregateRead, p query.Pending) ([]query.Bucket, error) {
	devices := make([]string, len(r.DeviceIDs))
	for i, id := range r.DeviceIDs {
		devices[i] = idgen.Compact(id)
	}
	fields := aggregateFields(r.Functions)
	stmt := tdx.NewQuery(r.Database.Name, "prop_"+idgen.Compact(r.ProductID)).
		Tenant(idgen.Compact(r.TenantID)).Devices(devices...).TimeRange(r.Start, r.End).
		Select(fields.selects(r.Column.Name)...).WhereAnyNotNull(r.Column.Name).PartitionByTbname().
		Interval(r.Interval, r.Offset, tdx.FillNone).SLimit(len(devices)).Limit(r.Windows)
	scan := func(rows *sql.Rows) (query.Bucket, error) { return fields.scan(rows, r.DeviceIDs, r.Column) }
	if query.WorkloadFrom(ctx) == query.Export {
		t := schema.ProductTable(r.Database.Name, schema.Key{TenantID: r.TenantID, ProductID: r.ProductID})
		return q.scoped(t).strictRead(ctx, stmt, p, scan)
	}
	items, err := q.read(ctx, stmt, p, scan)
	if errors.Is(err, tdx.ErrColumnNotFound) {
		known, lookupErr := q.actualColumns(ctx, r.Database.Name, r.ProductID, p)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if !known[r.Column.Name] {
			return nil, nil
		}
		items, err = q.read(ctx, stmt, p, scan)
	}
	return items, q.failure(ctx, err)
}

type aggregatePlan struct{ sum, twa, min, max, first, last bool }

// SUM 和 COUNT 支持多库 AVG。SPREAD、DIFF 使用原始类型的极值与首末值在合并后计算。
func aggregateFields(functions []query.Function) aggregatePlan {
	has := func(f query.Function) bool { return slices.Contains(functions, f) }
	return aggregatePlan{
		sum: has(query.Sum) || has(query.Average), twa: has(query.TimeWeighted),
		min: has(query.Minimum) || has(query.Spread), max: has(query.Maximum) || has(query.Spread),
		first: has(query.First) || has(query.Difference), last: has(query.Last) || has(query.Difference),
	}
}

func (f aggregatePlan) selects(col string) []tdx.Expr {
	fields := []tdx.Expr{tdx.TbName(), tdx.WStart(), tdx.Agg(tdx.AggCount, col)}
	if f.first || f.last || f.twa {
		fields = append(fields, tdx.Agg(tdx.AggFirst, "ts"), tdx.Agg(tdx.AggLast, "ts"))
	}
	if f.sum {
		fields = append(fields, tdx.SumDouble(col))
	}
	if f.twa {
		fields = append(fields, tdx.Agg(tdx.AggTWA, col))
	}
	if f.min {
		fields = append(fields, tdx.Agg(tdx.AggMin, col))
	}
	if f.max {
		fields = append(fields, tdx.Agg(tdx.AggMax, col))
	}
	if f.first {
		fields = append(fields, tdx.Agg(tdx.AggFirst, col))
	}
	if f.last {
		fields = append(fields, tdx.Agg(tdx.AggLast, col))
	}
	return fields
}

func (f aggregatePlan) scan(rows *sql.Rows, devices []uuid.UUID, col schema.Field) (query.Bucket, error) {
	var b query.Bucket
	var tb string
	var start, first, last time.Time
	args := []any{&tb, &start, &b.Count}
	if f.first || f.last || f.twa {
		args = append(args, &first, &last)
	}
	if f.sum {
		args = append(args, &b.Sum)
	}
	if f.twa {
		args = append(args, &b.TWA)
	}
	if f.min {
		args = append(args, &b.Min)
	}
	if f.max {
		args = append(args, &b.Max)
	}
	if f.first {
		args = append(args, &b.First)
	}
	if f.last {
		args = append(args, &b.Last)
	}
	if err := rows.Scan(args...); err != nil {
		return b, fmt.Errorf("读取聚合窗口: %w", err)
	}
	b.TS, b.FirstTS, b.LastTS = start.UnixMilli(), first.UnixMilli(), last.UnixMilli()
	err := normalizeBucket(&b, tb, devices, col)
	return b, err
}

func normalizeBucket(b *query.Bucket, table string, devices []uuid.UUID, col schema.Field) error {
	key, ok := strings.CutPrefix(table, "p_")
	id, err := idgen.FromCompact(key)
	if !ok || err != nil || !slices.Contains(devices, id) {
		return schema.ErrInvalidSchema
	}
	b.DeviceID = id
	for _, v := range []*any{&b.Min, &b.Max, &b.First, &b.Last} {
		*v, err = ColumnValue(col.Type, *v)
		if err != nil {
			return err
		}
	}
	return nil
}
