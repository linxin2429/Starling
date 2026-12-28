package tdengine

import (
	"context"
	"database/sql"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func publicationCount(w inspection.Published) (*tdx.Query, error) {
	stable := rollupStable(w.Granularity)
	if stable == "" || w.TenantID == uuid.Nil || w.ProductID == uuid.Nil || w.GenerationID == uuid.Nil ||
		w.WindowStart.IsZero() || w.Revision <= 0 {
		return nil, biz.ErrCoverageIncomplete
	}
	return tdx.NewQuery(schema.RollupDatabase, stable).
		Tenant(idgen.Compact(w.TenantID)).
		TimeRange(w.WindowStart, w.WindowStart.Add(rollup.Step(w.Granularity))).
		Where("product_id", tdx.OpEq, idgen.Compact(w.ProductID)).
		Where("generation_id", tdx.OpEq, idgen.Compact(w.GenerationID)).
		Select(tdx.Agg(tdx.AggCount, "")).Limit(1), nil
}

// PublishedCount 对单个已发布代次做只读汇总，缺表和查询失败不能解释为零行。
func (q Queries) PublishedCount(ctx context.Context, w inspection.Published, report query.Pending) (int64, error) {
	stmt, err := publicationCount(w)
	if err != nil {
		return 0, err
	}
	t := schema.Target{Database: schema.RollupDatabase, Stable: rollupStable(w.Granularity)}
	result, err := q.scoped(t).strictRead(ctx, stmt, report, func(rows *sql.Rows) (int64, error) {
		var count int64
		err := rows.Scan(&count)
		return count, err
	})
	if err != nil {
		return 0, err
	}
	if len(result) != 1 || result[0] < 0 {
		return 0, biz.ErrCoverageIncomplete
	}
	return result[0], nil
}
