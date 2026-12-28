package tdengine

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Properties 一次只查一个子表，表尚未写入时返回空结果，普通属性缺列时按实际结构补查一次。
func (q Queries) Properties(ctx context.Context, r query.PropertyRead, p query.Pending) ([]query.Record, error) {
	if r.Extended {
		rows, err := q.extensions(ctx, r, p)
		return rows, q.failure(ctx, err)
	}
	cols := orderedPropertyColumns(r.Columns)
	rows, err := q.raw(ctx, r, cols, p)
	if query.WorkloadFrom(ctx) == query.Export || !errors.Is(err, tdx.ErrColumnNotFound) {
		return rows, q.failure(ctx, err)
	}
	known, err := q.actualColumns(ctx, r.Database.Name, r.ProductID, p)
	if err != nil {
		return nil, err
	}
	cols = slices.DeleteFunc(cols, func(c propertyColumn) bool { return !known[c.Name] })
	if len(cols) == 0 {
		return nil, nil
	}
	rows, err = q.raw(ctx, r, cols, p)
	return rows, q.failure(ctx, err)
}

type propertyColumn struct {
	property string
	schema.Field
}

func orderedPropertyColumns(dir schema.Directory) []propertyColumn {
	var cols []propertyColumn
	for _, name := range slices.Sorted(maps.Keys(dir)) {
		for _, col := range dir[name].Columns {
			cols = append(cols, propertyColumn{property: name, Field: col})
		}
	}
	return cols
}

func (q Queries) raw(ctx context.Context, r query.PropertyRead, cols []propertyColumn, p query.Pending,
) ([]query.Record, error) {
	t := schema.ProductTable(r.Database.Name, schema.Key{TenantID: r.TenantID, ProductID: r.ProductID})
	stmt := deviceQuery(ctx, t, "p_", r.TenantID, r.DeviceID).Select(tdx.Col("ts"))
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
		stmt.Select(tdx.Col(c.Name))
	}
	stmt.WhereAnyNotNull(names...)
	withPage(stmt, r.Page, false)
	// 扫描回调可能在超时后继续运行，仅访问本次调用的私有状态。
	used := 0
	return q.scoped(t).read(ctx, stmt, p, func(rows *sql.Rows) (query.Record, error) {
		if used >= r.MaxBytes && r.MaxBytes > 0 {
			return query.Record{More: true}, nil
		}
		record, err := scanRecord(rows, cols)
		used += record.Bytes()
		return record, err
	})
}

func scanRecord(rows *sql.Rows, cols []propertyColumn) (query.Record, error) {
	var ts time.Time
	raw := make([]any, len(cols))
	dest := make([]any, len(cols)+1)
	dest[0] = &ts
	for i := range raw {
		dest[i+1] = &raw[i]
	}
	if err := rows.Scan(dest...); err != nil {
		return query.Record{}, fmt.Errorf("读取原始属性: %w", err)
	}
	record := query.Record{TS: ts.UnixMilli(), Values: make(map[string]any)}
	objects := make(map[string]map[string]any)
	for i, c := range cols {
		if raw[i] == nil {
			continue
		}
		v, err := ColumnValue(c.Type, raw[i])
		if err != nil {
			return query.Record{}, err
		}
		if c.Field.Field == "" {
			record.Values[c.property] = v
			continue
		}
		if objects[c.property] == nil {
			objects[c.property] = make(map[string]any)
		}
		objects[c.property][c.Field.Field] = v
	}
	for id, obj := range objects {
		data, err := json.Marshal(obj, json.Deterministic(true))
		if err != nil {
			return query.Record{}, fmt.Errorf("还原 struct: %w", err)
		}
		record.Values[id] = query.JSON(data)
	}
	return record, nil
}

func (q Queries) extensions(ctx context.Context, r query.PropertyRead, p query.Pending) ([]query.Record, error) {
	t := schema.Target{Database: r.Database.Name, Stable: schema.Extension}
	stmt := deviceQuery(ctx, t, "px_", r.TenantID, r.DeviceID).
		Select(tdx.Col("ts"), tdx.Col("mid"), tdx.Col("prop_id"), tdx.Col("value")).
		WhereIn("prop_id", slices.Sorted(maps.Keys(r.Columns))...)
	withPage(stmt, r.Page, true)
	return q.scoped(t).read(ctx, stmt, p, func(rows *sql.Rows) (query.Record, error) {
		var ts time.Time
		var mid, id, raw string
		if err := rows.Scan(&ts, &mid, &id, &raw); err != nil {
			return query.Record{}, fmt.Errorf("读取扩展属性: %w", err)
		}
		key, err := idgen.FromCompact(mid)
		if err != nil {
			return query.Record{}, err
		}
		var value any
		switch r.Columns[id].Ext {
		case tsl.ExtText:
			value = raw
		case tsl.ExtJSON:
			value = query.JSON(raw)
		default:
			return query.Record{}, schema.ErrInvalidSchema
		}
		return query.Record{TS: ts.UnixMilli(), MID: key, Values: map[string]any{id: value}}, nil
	})
}
