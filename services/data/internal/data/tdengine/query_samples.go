package tdengine

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// strictRead 在有完整性约束的查询中不能把缺库、缺超级表或缺列解释为空结果。
func (q Queries) strictRead[T any](ctx context.Context, stmt *tdx.Query, report query.Pending,
	scan func(*sql.Rows) (T, error),
) ([]T, error) {
	rows, done, err := tdx.QueryRows(ctx, q.Reader, stmt, scan)
	if err != nil {
		pending(done, report)
	}
	return rows, q.failure(ctx, q.schemaFailure(ctx, err))
}

// Samples 只从产品普通表或固定流水表读取非空观测。对事件与连接不读取参数、网络地址和节点。
func (q Queries) Samples(ctx context.Context, r analytics.SampleRead, report query.Pending,
) ([]analytics.Sample, error) {
	if r.DeviceID == uuid.Nil || r.ProductID == uuid.Nil || r.TenantID == uuid.Nil {
		return nil, biz.ErrPermissionDenied
	}
	stmt := sampleQuery(r)
	if stmt == nil {
		return nil, biz.ErrUnavailable
	}
	t := sampleTarget(r)
	return q.scoped(t).strictRead(ctx, stmt, report, func(rows *sql.Rows) (analytics.Sample, error) {
		return scanSample(rows, r)
	})
}

func sampleTarget(r analytics.SampleRead) schema.Target {
	switch r.Source {
	case coverage.Event:
		return schema.Target{Database: r.Database.Name, Stable: schema.Events}
	case coverage.Status:
		return schema.Target{Database: r.Database.Name, Stable: schema.Status}
	default:
		return schema.ProductTable(r.Database.Name, schema.Key{TenantID: r.TenantID, ProductID: r.ProductID})
	}
}

func sampleQuery(r analytics.SampleRead) *tdx.Query {
	var stmt *tdx.Query
	switch r.Source {
	case coverage.Raw:
		stmt = tdx.NewQuery(r.Database.Name, "prop_"+idgen.Compact(r.ProductID)).
			Select(tdx.Col("ts"), tdx.Col(r.Field.Name)).WhereAnyNotNull(r.Field.Name)
	case coverage.Event:
		stmt = tdx.NewQuery(r.Database.Name, schema.Events).Select(tdx.Col("ts"), tdx.Col("mid"), tdx.Col("event_id")).
			WhereIn("event_id", r.StartEvent, r.StopEvent)
	case coverage.Status:
		stmt = tdx.NewQuery(r.Database.Name, schema.Status).
			Select(tdx.Col("ts"), tdx.Col("mid"), tdx.Col("epoch"), tdx.Col("state"))
	default:
		return nil
	}
	stmt.Tenant(idgen.Compact(r.TenantID)).Devices(idgen.Compact(r.DeviceID)).
		Where("product_id", tdx.OpEq, idgen.Compact(r.ProductID))
	key := "mid"
	if r.Source == coverage.Raw {
		key = ""
	}
	withPage(stmt, r.Page, key)
	return stmt
}

func scanSample(rows *sql.Rows, r analytics.SampleRead) (analytics.Sample, error) {
	var x analytics.Sample
	if r.Source == coverage.Raw {
		var raw any
		if err := rows.Scan(&x.TS, &raw); err != nil {
			return x, fmt.Errorf("读取原始列: %w", err)
		}
		v, err := ColumnValue(r.Field.Type, raw)
		x.Value = v
		return x, err
	}
	var key, name string
	args := []any{&x.TS, &key}
	if r.Source == coverage.Status {
		args = append(args, &x.Epoch)
	}
	if err := rows.Scan(append(args, &name)...); err != nil {
		return x, fmt.Errorf("读取状态证据: %w", err)
	}
	mid, err := idgen.FromCompact(key)
	if err != nil || mid == uuid.Nil {
		return x, biz.ErrUnavailable
	}
	x.MID = mid
	if r.Source == coverage.Event {
		if name != r.StartEvent && name != r.StopEvent {
			return x, biz.ErrUnavailable
		}
		x.Value = name == r.StartEvent
		return x, nil
	}
	if x.Epoch < 1 {
		return x, biz.ErrUnavailable
	}
	switch name {
	case "online":
		x.Rank, x.Value = 1, "ONLINE"
	case "sleep":
		x.Rank, x.Value = 2, "SLEEP"
	case "offline":
		x.Rank, x.Value = 3, "OFFLINE"
	default:
		return x, biz.ErrUnavailable
	}
	return x, nil
}
