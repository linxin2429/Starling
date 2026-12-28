package tdengine

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func rollupStable(grain string) string {
	if grain == "hour" {
		return schema.RollupHour
	}
	if grain == "day" {
		return schema.RollupDay
	}
	return ""
}

func stagedRow(b rollup.Batch, i int, f schema.Field, m analytics.Metric) []any {
	mid := idgen.Derive(b.ID, uint32(i+1)) //nolint:gosec // 批内序号范围为 1 到 1000
	r := make([]any, 17)
	r[0], r[1], r[2] = b.Start, idgen.Compact(mid), idgen.Compact(b.GenerationID)
	r[3], r[4], r[5] = b.Paths[i%len(b.Paths)], int(f.Type), m.Count
	if m.Count == 0 {
		return r
	}
	r[6], r[7], r[8] = m.Total(), time.UnixMilli(m.FirstTS), time.UnixMilli(m.LastTS)
	pos := 13
	if _, ok := m.First.(int64); ok {
		pos = 9
	}
	r[pos], r[pos+1], r[pos+2], r[pos+3] = m.Min, m.Max, m.First, m.Last
	return r
}

func bindRollup(b rollup.Batch, fields []schema.Field, metrics []analytics.Metric, now time.Time) *tdx.Batch {
	stable := rollupStable(b.Granularity)
	_, prefix := tableNames(schema.Target{Database: schema.RollupDatabase, Stable: stable})
	spec, _ := tdx.LookupDatabase(schema.RollupDatabase)
	x := &tdx.Batch{
		DB: schema.RollupDatabase, STable: stable, Kind: stable,
		TagNames:  []string{"tenant_id", "product_id", "device_id"},
		NotBefore: now.Add(-time.Duration(spec.KeepDays) * 24 * time.Hour),
	}
	for _, col := range schema.Fixed(stable) {
		x.Columns = append(x.Columns, col.Name)
	}
	for i, id := range b.Devices {
		device := idgen.Compact(id)
		table := tdx.TableRows{Name: prefix + "_" + device, Tags: []string{
			idgen.Compact(b.TenantID),
			idgen.Compact(b.ProductID), device,
		}}
		for j, f := range fields {
			idx := i*len(fields) + j
			table.Rows = append(table.Rows, stagedRow(b, idx, f, metrics[idx]))
		}
		x.Tables = append(x.Tables, table)
	}
	return x
}

// WriteRollup 在固定列模板内覆写整个批次。任意非法行或确认计数不匹配都不能推进发布。
func (w Writer) WriteRollup(ctx context.Context, b rollup.Batch, fields []schema.Field,
	metrics []analytics.Metric,
) error {
	if err := b.Check(fields, metrics); err != nil {
		return err
	}
	x := bindRollup(b, fields, metrics, w.Clock.Now())
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r, err := w.Client.WriteBatch(ctx, x)
	switch {
	case errors.Is(err, tdx.ErrInvalidData), errors.Is(err, tdx.ErrExpired), errors.Is(err, tdx.ErrValueTooLong):
		return rollup.ErrIntegrity
	case err != nil:
		return biz.ErrUnavailable.WithCause(err)
	case len(r.Invalid) != 0 || r.Expired != 0:
		return rollup.ErrIntegrity
	case r.Rows != b.Rows() || r.Affected != r.Rows:
		return biz.ErrUnavailable
	}
	return nil
}
