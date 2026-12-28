package tdengine

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Published 限定归属、设备、时段、代次与属性，不按写入时间猜测当前结果。
func (q Queries) Published(ctx context.Context, r rollup.PublishedRead, p query.Pending) ([]rollup.Row, error) {
	devices := make([]string, len(r.Devices))
	for i, id := range r.Devices {
		devices[i] = idgen.Compact(id)
	}
	generations := make([]string, len(r.Generations))
	for i, id := range r.Generations {
		generations[i] = idgen.Compact(id)
	}
	stable := rollupStable(r.Granularity)
	if stable == "" {
		return nil, rollup.ErrIntegrity
	}
	fields := []tdx.Expr{tdx.Col("tenant_id"), tdx.Col("product_id"), tdx.Col("device_id"), tdx.Col("ts")}
	for _, c := range schema.Fixed(stable)[2:] {
		fields = append(fields, tdx.Col(c.Name))
	}
	tenant, product := idgen.Compact(r.TenantID), idgen.Compact(r.ProductID)
	stmt := tdx.NewQuery(schema.RollupDatabase, stable).Tenant(tenant).Devices(devices...).
		TimeRange(r.Start, r.End).Select(fields...).WhereIn("generation_id", generations...).
		WhereIn("property_path", r.Paths...).Limit(r.Limit)
	t := schema.Target{Database: schema.RollupDatabase, Stable: stable}
	return q.scoped(t).strictRead(ctx, stmt, p, func(rows *sql.Rows) (rollup.Row, error) {
		return scanRollup(rows,
			tenant, product)
	})
}

type rollupStats struct {
	count       int64
	sum         sql.NullFloat64
	first, last sql.NullTime
	integers    [4]sql.NullInt64
	floats      [4]sql.NullFloat64
}

func (v rollupStats) metric(kind tsl.Type) (analytics.Metric, error) {
	if v.count == 0 {
		if v != (rollupStats{}) {
			return analytics.Metric{}, rollup.ErrIntegrity
		}
		return analytics.Metric{}, nil
	}
	if !v.sum.Valid || !v.first.Valid || !v.last.Valid {
		return analytics.Metric{}, rollup.ErrIntegrity
	}
	m := analytics.Metric{
		Count: v.count, Sum: v.sum.Float64, FirstTS: v.first.Time.UnixMilli(),
		LastTS: v.last.Time.UnixMilli(),
	}
	integer := kind == tsl.TypeInt || kind == tsl.TypeLong
	for i, p := range []*any{&m.Min, &m.Max, &m.First, &m.Last} {
		if v.integers[i].Valid != integer || v.floats[i].Valid == integer {
			return analytics.Metric{}, rollup.ErrIntegrity
		}
		if integer {
			*p = v.integers[i].Int64
		} else {
			*p = v.floats[i].Float64
		}
	}
	return m, nil
}

func scanRollup(rows *sql.Rows, tenant, product string) (rollup.Row, error) {
	var out rollup.Row
	var t, p, d, g string
	var stats rollupStats
	args := make([]any, 0, 19)
	args = append(args,
		&t, &p, &d, &out.Start, &g, &out.Path, &out.Type, &stats.count, &stats.sum, &stats.first,
		&stats.last,
	)
	for i := range stats.integers {
		args = append(args, &stats.integers[i])
	}
	for i := range stats.floats {
		args = append(args, &stats.floats[i])
	}
	if err := rows.Scan(args...); err != nil {
		return rollup.Row{}, fmt.Errorf("读取已发布统计分量: %w", err)
	}
	if t != tenant || p != product || out.Start.IsZero() {
		return rollup.Row{}, rollup.ErrIntegrity
	}
	var err error
	out.DeviceID, err = idgen.FromCompact(d)
	if err != nil {
		return out, rollup.ErrIntegrity
	}
	out.GenerationID, err = idgen.FromCompact(g)
	if err != nil {
		return out, rollup.ErrIntegrity
	}
	out.Start = out.Start.UTC().Truncate(time.Millisecond)
	out.Metric, err = stats.metric(out.Type)
	return out, err
}
