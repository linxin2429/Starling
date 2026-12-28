package tdengine

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// Measurements 只读普通表或合格镜像的双属性物理行，显式读取标签，保留空值及重复行。
func (r *Reader) Measurements(ctx context.Context, s verify.Series, mirror bool) ([]verify.Measurement, error) {
	stable, prefix := "prop_", "p_"
	if mirror {
		stable, prefix = "rprop_", "rp_"
	}
	cols := []tdx.Expr{tdx.TbName(), tdx.Col("tenant_id"), tdx.Col("product_id"), tdx.Col("device_id"), tdx.Col("ts")}
	for _, name := range []string{"seq", "temp"} {
		col, err := tsl.ColumnName(name, "")
		if err != nil {
			return nil, err
		}
		cols = append(cols, tdx.Col(col))
	}
	if mirror {
		cols = append(cols, tdx.Col("mid"), tdx.Col("receive_time"), tdx.Col("source_partition"), tdx.Col("source_seq"))
	}
	return readSegments(ctx, s, func(part verify.Series) ([]verify.Measurement, error) {
		q := query(part, stable+compact(part.Product)).Select(cols...).Limit(segmentLimit + 1)
		return read(ctx, r, q, func(row *sql.Rows) (verify.Measurement, error) {
			return scanMeasurement(row, prefix, mirror)
		})
	})
}

func scanMeasurement(row *sql.Rows, prefix string, mirror bool) (verify.Measurement, error) {
	var m verify.Measurement
	var table, tenant, product, device, mid string
	var ts, received time.Time
	var seq sql.NullInt64
	var temp sql.NullFloat64
	fields := []any{&table, &tenant, &product, &device, &ts, &seq, &temp}
	if mirror {
		fields = append(fields, &mid, &received, &m.Partition, &m.SourceSeq)
	}
	if err := row.Scan(fields...); err != nil {
		return m, err
	}
	if table != prefix+device {
		return m, errors.New("双属性子表与设备标签不一致")
	}
	fieldsID := []string{tenant, product, device}
	if mirror {
		fieldsID = append(fieldsID, mid)
	}
	out := [4]*string{&m.Tenant, &m.Product, &m.Device, &m.Mid}
	for i, raw := range fieldsID {
		id, err := idgen.FromCompact(raw)
		if err != nil {
			return m, err
		}
		*out[i] = id.String()
	}
	m.MS = ts.UnixMilli()
	m.Seq, m.Temperature, m.Complete = seq.Int64, temp.Float64, seq.Valid && temp.Valid
	if mirror {
		m.ReceivedMS = received.UnixMilli()
	}
	return m, nil
}
