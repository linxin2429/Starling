// Package tdengine 将 data 领域的时序读写适配为 tdx 受限查询和类型化批量写入。
package tdengine

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// ReadHandle 将 API 的只读连接和 writer 的回填连接都限制在查询接口中。
type ReadHandle = tdx.Querier

// LatestRequest 请求单设备、单档位库的属性最新值。Pending 在调用方超时但驱动尚未结束时回调。
type LatestRequest struct {
	TenantID, ProductID, DeviceID uuid.UUID
	Database                      route.Database
	Directory                     schema.Directory
	Now                           time.Time
	Pending                       func(<-chan struct{})
}

type sample struct {
	time  time.Time
	value any
}

func (r LatestRequest) pending(done <-chan struct{}) {
	if done == nil || r.Pending == nil {
		return
	}
	select {
	case <-done:
	default:
		r.Pending(done)
	}
}

func (r LatestRequest) query(prefix string) *tdx.Query {
	return tdx.NewQuery(r.Database.Name, prefix+"_"+idgen.Compact(r.DeviceID)).
		Tenant(idgen.Compact(r.TenantID)).
		TimeRange(r.Database.Since(r.Now), r.Now.Add(6*time.Minute)).
		Limit(1)
}

// Latest 分列读取最新非空采样。普通展示允许尚未建表的子表和未完成 DDL 的新列返回空值。
func Latest(ctx context.Context, db ReadHandle, req LatestRequest) (map[string]latest.Value, error) {
	read := latestRead{LatestRequest: req}
	return read.values(ctx, db)
}

// clipped 汇总本次读取所有分块和扩展属性遇到的物理缺失，与已读列的值是否为空无关。
type latestRead struct {
	LatestRequest
	clipped bool
}

func (r *latestRead) values(ctx context.Context, db ReadHandle) (map[string]latest.Value, error) {
	if !r.valid() {
		return nil, tdx.ErrInvalidQuery
	}
	result := make(map[string]latest.Value, len(r.Directory))
	var fields []schema.Field
	ids := slices.Sorted(maps.Keys(r.Directory))
	for _, id := range ids {
		p := r.Directory[id]
		if p.Ext == 0 {
			fields = append(fields, p.Columns...)
			continue
		}
		v, err := r.extension(ctx, db, p)
		if err != nil {
			return nil, fmt.Errorf("读取扩展属性: %w", err)
		}
		if v.Value != nil {
			result[id] = v
		}
	}
	samples := make(map[string]sample, len(fields))
	for cols := range slices.Chunk(fields, 100) {
		chunk, err := r.chunk(ctx, db, cols)
		if err != nil {
			return nil, fmt.Errorf("读取属性最新值: %w", err)
		}
		maps.Copy(samples, chunk)
	}
	for _, id := range ids {
		p := r.Directory[id]
		if p.Ext != 0 {
			continue
		}
		v, err := assemble(p.Columns, samples)
		if err != nil {
			return nil, err
		}
		if v.Value != nil {
			result[id] = v
		}
	}
	return result, nil
}

func (r *latestRead) extension(ctx context.Context, db ReadHandle, p schema.Property) (latest.Value, error) {
	q := r.query("px").Select(tdx.Col("ts"), tdx.Col("value")).Where("prop_id", tdx.OpEq, p.ID).
		OrderByKey(tdx.OrderDesc, "mid")
	rows, done, err := tdx.QueryRows(ctx, db, q, func(rows *sql.Rows) (latest.Value, error) {
		var ts time.Time
		var raw string
		if err := rows.Scan(&ts, &raw); err != nil {
			return latest.Value{}, fmt.Errorf("解析扩展属性: %w", err)
		}
		value := &eventv1.PropertyValue{}
		switch p.Ext {
		case tsl.ExtText:
			value.Value = &eventv1.PropertyValue_StringValue{StringValue: raw}
		case tsl.ExtJSON:
			value.Value = &eventv1.PropertyValue_JsonValue{JsonValue: raw}
		default:
			return latest.Value{}, schema.ErrInvalidSchema
		}
		return latest.Value{SampleTime: ts, Value: value}, nil
	})
	if err != nil {
		r.pending(done)
		if errors.Is(err, tdx.ErrTableNotFound) {
			r.clipped = true
			return latest.Value{}, nil
		}
		return latest.Value{}, err
	}
	if len(rows) == 0 {
		return latest.Value{}, nil
	}
	return rows[0], nil
}

func (r *latestRead) chunk(ctx context.Context, db ReadHandle, fields []schema.Field) (map[string]sample, error) {
	values, err := r.read(ctx, db, fields)
	if !errors.Is(err, tdx.ErrColumnNotFound) {
		return values, err
	}
	// 和普通展示共用发布至 DDL 落地期间的兼容重读，回填须另记首次列缺失。
	r.clipped = true
	actual, done, err := db.SuperTableColumnsWithDone(ctx, r.Database.Name, "prop_"+idgen.Compact(r.ProductID))
	if err != nil {
		r.pending(done)
		if errors.Is(err, tdx.ErrTableNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("核对属性列: %w", err)
	}
	known := make(map[string]bool, len(actual))
	for _, col := range actual {
		known[col] = true
	}
	fields = slices.DeleteFunc(slices.Clone(fields), func(f schema.Field) bool { return !known[f.Name] })
	if len(fields) == 0 {
		return nil, nil
	}
	return r.read(ctx, db, fields)
}

func (r *latestRead) read(ctx context.Context, db ReadHandle, fields []schema.Field) (map[string]sample, error) {
	q := r.query("p")
	for i, f := range fields {
		q.Select(tdx.LastWithTime(f.Name, "t"+strconv.Itoa(i))...)
	}
	rows, done, err := tdx.QueryRows(ctx, db, q, func(rows *sql.Rows) (map[string]sample, error) {
		return scanSamples(rows, fields)
	})
	if err != nil {
		r.pending(done)
		if errors.Is(err, tdx.ErrTableNotFound) {
			r.clipped = true
			return nil, nil
		}
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

func scanSamples(rows *sql.Rows, fields []schema.Field) (map[string]sample, error) {
	raw := make([]any, len(fields))
	times := make([]sql.NullTime, len(fields))
	args := make([]any, 2*len(fields))
	for i := range fields {
		args[2*i], args[2*i+1] = &raw[i], &times[i]
	}
	if err := rows.Scan(args...); err != nil {
		return nil, fmt.Errorf("解析属性采样: %w", err)
	}
	samples := make(map[string]sample, len(fields))
	for i, f := range fields {
		if raw[i] == nil || !times[i].Valid {
			continue
		}
		value, err := ColumnValue(f.Type, raw[i])
		if err != nil {
			return nil, err
		}
		samples[f.Name] = sample{time: times[i].Time, value: value}
	}
	return samples, nil
}

func assemble(fields []schema.Field, samples map[string]sample) (latest.Value, error) {
	var newest time.Time
	for _, f := range fields {
		if s := samples[f.Name]; s.time.After(newest) {
			newest = s.time
		}
	}
	if newest.IsZero() {
		return latest.Value{}, nil
	}
	value := &eventv1.PropertyValue{}
	if len(fields) == 1 && fields[0].Field == "" {
		switch v := samples[fields[0].Name].value.(type) {
		case int64:
			value.Value = &eventv1.PropertyValue_IntValue{IntValue: v}
		case float64:
			value.Value = &eventv1.PropertyValue_DoubleValue{DoubleValue: v}
		case bool:
			value.Value = &eventv1.PropertyValue_BoolValue{BoolValue: v}
		case string:
			value.Value = &eventv1.PropertyValue_StringValue{StringValue: v}
		default:
			return latest.Value{}, schema.ErrInvalidSchema
		}
	} else {
		obj := make(map[string]any)
		for _, f := range fields {
			if s := samples[f.Name]; s.time.Equal(newest) {
				obj[f.Field] = s.value
			}
		}
		raw, err := json.Marshal(obj, json.Deterministic(true))
		if err != nil {
			return latest.Value{}, fmt.Errorf("组装 struct 属性: %w", err)
		}
		value.Value = &eventv1.PropertyValue_JsonValue{JsonValue: string(raw)}
	}
	return latest.Value{SampleTime: newest, Value: value}, nil
}

func (r LatestRequest) valid() bool {
	return r.TenantID != uuid.Nil && r.ProductID != uuid.Nil && r.DeviceID != uuid.Nil &&
		r.Database.KeepDays > 0 && !r.Now.IsZero()
}
