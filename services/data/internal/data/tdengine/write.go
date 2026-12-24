package tdengine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// BatchClient 只允许执行类型化写入，不能借此创建超级表。
type BatchClient interface {
	WriteBatch(ctx context.Context, b *tdx.Batch) (tdx.WriteResult, error)
}

// Writer 使用 STMT2 绑定参数。Guard 只在 cmd_log 启用，且每一次实际执行（包括重试）都检查。
type Writer struct {
	Client BatchClient
	Clock  clock.Clock
	Guard  func(context.Context) error
}

func tableNames(t schema.Target) (kind, prefix string) {
	if t.Product != (schema.Key{}) {
		return "prop", "p"
	}
	prefixes := map[string]string{
		schema.Extension: "px", schema.Events: "ev", schema.Status: "st", schema.Commands: "cmd",
		schema.Messages: "msg", schema.Connections: "conn",
	}
	return t.Stable, prefixes[t.Stable]
}

func (w Writer) bind(batch ingest.Batch) (*tdx.Batch, error) {
	spec, ok := tdx.LookupDatabase(batch.Target.Database)
	if !ok {
		return nil, schema.ErrDatabaseMissing
	}
	kind, prefix := tableNames(batch.Target)
	if prefix == "" || len(batch.Columns) < 2 || batch.Columns[0] != "ts" || len(batch.Rows) == 0 {
		return nil, ingest.ErrInvalid
	}
	cutoff := w.Clock.Now().Add(-time.Duration(spec.KeepDays-1) * 24 * time.Hour)
	tables, err := bindTables(batch, prefix)
	if err != nil {
		return nil, err
	}
	return &tdx.Batch{
		DB: spec.Name, STable: batch.Target.Stable, Kind: kind, Columns: batch.Columns,
		TagNames:  []string{"tenant_id", "product_id", "device_id"},
		NotBefore: cutoff,
		Tables:    tables,
	}, nil
}

type tableSlot struct {
	table int
	first int
}

// 子表以设备 ID 命名。一个批次中的相同设备必须拥有相同标签，独立批次合并执行时也要检查。
func bindTables(batch ingest.Batch, prefix string) ([]tdx.TableRows, error) {
	n, width := len(batch.Rows), len(batch.Columns)
	tables := make([]tdx.TableRows, 0, n)
	slots := make(map[uuid.UUID]tableSlot, n)
	// 一批中通常每台设备仅一行。共用连续存储，切片容量限制在本行，追加同设备后续行不会覆盖相邻行。
	storage := make([]any, n*width)
	firstRows := make([][]any, n)
	tags := make([]string, 3*n)
	var last tagValues
	for i := range batch.Rows {
		r := &batch.Rows[i]
		if k := batch.Target.Product; k != (schema.Key{}) && (k.TenantID != r.TenantID || k.ProductID != r.ProductID) {
			return nil, ingest.ErrInvalid
		}
		values := storage[i*width : (i+1)*width : (i+1)*width]
		values[0] = r.At
		for j, col := range batch.Columns[1:] {
			values[j+1] = r.Values[col]
		}
		if slot, ok := slots[r.DeviceID]; ok {
			if batch.Rows[slot.first].Device != r.Device {
				return nil, ingest.ErrInvalid
			}
			t := &tables[slot.table]
			t.Rows = append(t.Rows, values)
			continue
		}
		slots[r.DeviceID] = tableSlot{table: len(tables), first: i}
		firstRows[i] = values
		tag := tags[3*i : 3*i+3 : 3*i+3]
		last.bind(tag, r.Device)
		tables = append(tables, tdx.TableRows{
			Name: prefix + "_" + tag[2],
			Tags: tag,
			Rows: firstRows[i : i+1 : i+1],
		})
	}
	return tables, nil
}

// 同产品连续写入只需编码一次租户和产品标识，跨租户混合的固定表按实际归属刷新。
type tagValues struct {
	device          ingest.Device
	tenant, product string
}

func (v *tagValues) bind(tags []string, device ingest.Device) {
	if v.tenant == "" || v.device.TenantID != device.TenantID {
		v.tenant = idgen.Compact(device.TenantID)
	}
	if v.product == "" || v.device.ProductID != device.ProductID {
		v.product = idgen.Compact(device.ProductID)
	}
	v.device = device
	tags[0], tags[1], tags[2] = v.tenant, v.product, idgen.Compact(device.DeviceID)
}

// 驱动按子表内行号报告拒绝原因。仅在确实有坏行时还原原始位置。
func rowIndices(batch ingest.Batch) map[string][]int {
	_, prefix := tableNames(batch.Target)
	indices := make(map[string][]int)
	for i := range batch.Rows {
		name := prefix + "_" + idgen.Compact(batch.Rows[i].DeviceID)
		indices[name] = append(indices[name], i)
	}
	return indices
}

func classifyWrite(err error) error {
	switch {
	case errors.Is(err, tdx.ErrValueTooLong), errors.Is(err, tdx.ErrSchemaMismatch):
		return errors.Join(ingest.ErrMismatch, err)
	case errors.Is(err, tdx.ErrExpired):
		return errors.Join(ingest.ErrExpired, err)
	case errors.Is(err, tdx.ErrInvalidData):
		return errors.Join(ingest.ErrInvalid, err)
	case errors.Is(err, tdx.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		return errors.Join(ingest.ErrUnavailable, err)
	default:
		return err
	}
}

// Write 把驱动的「子表、子表内行号」转换回当前批次的行号。
func (w Writer) Write(ctx context.Context, batch ingest.Batch) (ingest.Rejected, error) {
	b, err := w.bind(batch)
	if err != nil {
		return nil, err
	}
	if w.Guard != nil {
		if err := w.Guard(ctx); err != nil {
			return nil, fmt.Errorf("写入前检查租约: %w", err)
		}
	}
	result, err := w.Client.WriteBatch(ctx, b)
	if err != nil {
		return nil, fmt.Errorf("批量写入 %s: %w", b.Kind, classifyWrite(err))
	}
	if len(result.Invalid) == 0 && result.Expired == 0 {
		return nil, nil
	}
	rejected := make(ingest.Rejected, len(result.Invalid)+result.Expired)
	// 规划和实际绑定之间跨过 KEEP 截止时刻的行也必须计入 expired。
	if result.Expired > 0 {
		for i := range batch.Rows {
			if batch.Rows[i].At.Before(b.NotBefore) {
				rejected[i] = ingest.ErrExpired
			}
		}
	}
	if len(result.Invalid) == 0 {
		return rejected, nil
	}
	return classifyRows(result.Invalid, rowIndices(batch), rejected)
}

func classifyRows(invalid []tdx.InvalidRow, indices map[string][]int, rejected ingest.Rejected,
) (ingest.Rejected, error) {
	for _, bad := range invalid {
		rows := indices[bad.Table]
		if len(rows) == 0 || bad.Row < -1 || bad.Row >= len(rows) {
			return nil, errors.New("写入结果的子表或位置无效")
		}
		if bad.Row == -1 {
			for _, index := range rows {
				rejected[index] = classifyWrite(bad.Err)
			}
		} else {
			rejected[rows[bad.Row]] = classifyWrite(bad.Err)
		}
	}
	return rejected, nil
}
