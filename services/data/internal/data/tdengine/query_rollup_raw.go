package tdengine

import (
	"context"
	"database/sql"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// RollupRaw 单库以原始表按设备直接计算整小时或整日分量，列缺失不能当作零样本。
func (q Queries) RollupRaw(ctx context.Context, r query.AggregateRead, p query.Pending) ([]query.Bucket, error) {
	devices := make([]string, len(r.DeviceIDs))
	for i, id := range r.DeviceIDs {
		devices[i] = idgen.Compact(id)
	}
	fields := aggregatePlan{sum: true, min: true, max: true, first: true, last: true}
	stmt := tdx.NewQuery(r.Database.Name, "prop_"+idgen.Compact(r.ProductID)).
		Tenant(idgen.Compact(r.TenantID)).Devices(devices...).TimeRange(r.Start, r.End).
		Select(fields.selects(r.Column.Name)...).WhereAnyNotNull(r.Column.Name).PartitionByTbname().
		Interval(r.Interval, 0, tdx.FillNone).SLimit(len(devices)).Limit(1)
	t := schema.ProductTable(r.Database.Name, schema.Key{TenantID: r.TenantID, ProductID: r.ProductID})
	return q.scoped(t).strictRead(ctx, stmt, p, func(rows *sql.Rows) (query.Bucket, error) {
		return fields.scan(rows, r.DeviceIDs, r.Column)
	})
}
