package tdengine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/queryvalue"
)

// Queries 只使用 data-api 的只读句柄，不持有任何 DDL 或写入能力。
type Queries struct {
	Reader *tdx.Reader
	Logger *slog.Logger
}

// Latest 复用回填语句及各字段采样时间的合并逻辑。
func (q Queries) Latest(ctx context.Context, r query.Origin, dir schema.Directory, now time.Time, p query.Pending) (
	query.Samples, error,
) {
	values, err := Latest(ctx, q.Reader, LatestRequest{
		TenantID: r.TenantID, ProductID: r.ProductID, DeviceID: r.DeviceID, Database: r.Database,
		Directory: dir, Now: now, Pending: p,
	})
	if err != nil {
		return nil, q.failure(ctx, err)
	}
	return queryvalue.Samples(values)
}

func (q Queries) failure(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, tdx.ErrUnavailable):
		return fmt.Errorf("%w: %w", query.ErrDisconnected, err)
	default:
		// 业务字面量和协议正文可能出现在驱动错误中，只记录受控错误码。
		if q.Logger != nil {
			q.Logger.ErrorContext(ctx, "时序查询失败", "reason", errorx.ReasonOf(err))
		}
		return biz.ErrUnavailable.WithCause(err)
	}
}

func pending(done <-chan struct{}, report query.Pending) {
	if done == nil || report == nil {
		return
	}
	select {
	case <-done:
	default:
		report(done)
	}
}

func (q Queries) read[T any](ctx context.Context, stmt *tdx.Query, report query.Pending,
	scan func(*sql.Rows) (T, error)) (
	[]T, error,
) {
	values, done, err := tdx.QueryRows(ctx, q.Reader, stmt, scan)
	if err != nil {
		pending(done, report)
	}
	if errors.Is(err, tdx.ErrTableNotFound) {
		return nil, nil
	}
	return values, err
}

func (q Queries) actualColumns(ctx context.Context, db string, product uuid.UUID, p query.Pending,
) (map[string]bool, error) {
	cols, done, err := q.Reader.SuperTableColumnsWithDone(ctx, db, "prop_"+idgen.Compact(product))
	if err != nil {
		pending(done, p)
		if errors.Is(err, tdx.ErrTableNotFound) {
			return nil, nil
		}
		return nil, q.failure(ctx, err)
	}
	out := make(map[string]bool, len(cols))
	for _, col := range cols {
		out[col] = true
	}
	return out, nil
}

func direction(ascending bool) tdx.Order {
	if ascending {
		return tdx.OrderAsc
	}
	return tdx.OrderDesc
}

func withPage(stmt *tdx.Query, page query.Page, compound bool) {
	stmt.TimeRange(page.Start, page.End).Limit(page.Limit)
	order := direction(page.Ascending)
	if compound {
		stmt.OrderByKey(order, "mid")
	} else {
		stmt.OrderBy(order)
	}
	switch {
	case page.After.TS.IsZero():
	case page.After.MID != uuid.Nil:
		stmt.After(tdx.Cursor{TS: page.After.TS, KeyColumn: "mid", Key: idgen.Compact(page.After.MID)})
	case page.Ascending:
		stmt.Where("ts", tdx.OpGt, page.After.TS)
	default:
		stmt.Where("ts", tdx.OpLt, page.After.TS)
	}
}
