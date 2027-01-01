package tdengine

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func mirrorTarget(r *ruleagg.MirrorRead) schema.Target {
	return schema.MirrorTable(r.Database.Name, schema.Key{TenantID: r.TenantID, ProductID: r.ProductID})
}

func mirrorQuery(r *ruleagg.MirrorRead) *tdx.Query {
	ids := make([]string, len(r.Devices))
	for i, id := range r.Devices {
		ids[i] = idgen.Compact(id)
	}
	target := mirrorTarget(r)
	return tdx.NewQuery(r.Database.Name, target.Stable).Tenant(idgen.Compact(r.TenantID)).
		Devices(ids...).WhereAnyNotNull(r.Field.Name).SourcePrefix(r.Upper)
}

func countQuery(r *ruleagg.MirrorRead) *tdx.Query {
	duration := r.End.Sub(r.Start)
	width := duration.Milliseconds()
	offset := ((r.Start.UnixMilli() % width) + width) % width
	return mirrorQuery(r).Select(tdx.TbName(), tdx.WStart(), tdx.Agg(tdx.AggCount, r.Field.Name)).
		TimeRange(r.Start, r.End).PartitionByTbname().
		Interval(duration, time.Duration(offset)*time.Millisecond, tdx.FillNone).
		SLimit(len(r.Devices)).Limit(1)
}

// Counts 只规划物理候选行数，逐设备确认恰为一个闭合的窗口。
func (q Queries) Counts(ctx context.Context, r ruleagg.MirrorRead, p query.Pending) (map[uuid.UUID]int64, error) {
	if r.End.Sub(r.Start) < time.Second {
		return nil, biz.ErrCoverageIncomplete
	}
	type result struct {
		device uuid.UUID
		count  int64
	}
	items, err := q.scoped(mirrorTarget(&r)).strictRead(ctx, countQuery(&r), p, func(rows *sql.Rows) (result, error) {
		var name string
		var ts time.Time
		var count int64
		if err := rows.Scan(&name, &ts, &count); err != nil {
			return result{}, fmt.Errorf("读取镜像物理行数: %w", err)
		}
		raw, ok := strings.CutPrefix(name, "rp_")
		id, err := idgen.FromCompact(raw)
		if !ok || err != nil || !ts.Equal(r.Start) || count < 0 || !slices.Contains(r.Devices, id) {
			return result{}, biz.ErrCoverageIncomplete
		}
		return result{id, count}, nil
	})
	if err != nil {
		return nil, err
	}
	out := make(map[uuid.UUID]int64, len(items))
	for _, x := range items {
		if _, dup := out[x.device]; dup {
			return nil, biz.ErrCoverageIncomplete
		}
		out[x.device] = x.count
	}
	return out, nil
}

func candidateQuery(r *ruleagg.MirrorRead) *tdx.Query {
	stmt := mirrorQuery(r).Select(tdx.Col("device_id"), tdx.Col("ts"), tdx.Col("mid"), tdx.Col("receive_time"),
		tdx.Col("source_partition"), tdx.Col("source_seq"), tdx.Col(r.Field.Name))
	withPage(stmt, r.Page, "mid")
	return stmt
}

// Candidates 从每库最后已消费的复合主键继续，严格限制设备和每分区的序号上界。
func (q Queries) Candidates(ctx context.Context, r ruleagg.MirrorRead, p query.Pending) ([]ruleagg.Candidate, error) {
	reader := q.scoped(mirrorTarget(&r))
	return reader.strictRead(ctx, candidateQuery(&r), p, func(rows *sql.Rows) (ruleagg.Candidate, error) {
		var x ruleagg.Candidate
		var device, mid string
		var raw any
		if err := rows.Scan(&device, &x.TS, &mid, &x.Received, &x.Partition, &x.Sequence, &raw); err != nil {
			return x, fmt.Errorf("读取镜像观测: %w", err)
		}
		var err error
		if x.DeviceID, err = idgen.FromCompact(device); err != nil {
			return x, err
		}
		if x.MID, err = idgen.FromCompact(mid); err != nil {
			return x, err
		}
		x.Value, err = ColumnValue(r.Field.Type, raw)
		return x, err
	})
}
