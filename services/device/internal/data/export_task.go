package data

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 导出的范围查询（设计第 6.9、8.6 节）：在设备范围查询的条件（租户、未删除、数据范围、DSL，复用 deviceWhere 与 DSL 编译器）
// 之外加上界时间 created_at ≤ 首步开始时间，按 (created_at, id) 升序键集分页，复用 idx_device_tenant_id_created_at_id。
// 与列表相同经 describe-exec 执行（片段含 jsonb 的 ?）。在业务池上执行（导出 durable 的连接预算，第 6.9 节）。

// ExportQueryRepo 实现 biz.ExportQueryRepo。
type ExportQueryRepo struct{ d *Data }

var _ biz.ExportQueryRepo = (*ExportQueryRepo)(nil)

// NewExportQueryRepo 创建导出查询仓储；d 为业务池的数据层。
func NewExportQueryRepo(d *Data) *ExportQueryRepo { return &ExportQueryRepo{d: d} }

// exportWhere 返回导出的 WHERE 条件与参数。
func exportWhere(tenantID uuid.UUID, q biz.ExportQuery) (string, []any, error) {
	where, args, err := deviceWhere(tenantID, q.Filter, q.Scope)
	if err != nil {
		return "", nil, err
	}
	return where + " AND d.created_at <= ?", append(args, q.Upper.UTC()), nil
}

// exportListSQL 返回导出分页读取的 SQL 与参数。
func exportListSQL(tenantID uuid.UUID, q biz.ExportQuery) (string, []any, error) {
	where, args, err := exportWhere(tenantID, q)
	if err != nil {
		return "", nil, err
	}
	if q.After != nil {
		where += " AND (d.created_at, d.id) > (?, ?)"
		args = append(args, q.After.CreatedAt.UTC(), q.After.ID)
	}
	return "SELECT " + deviceSelectColumns + deviceFrom + " WHERE " + where +
		" ORDER BY d.created_at ASC, d.id ASC LIMIT ?", append(args, q.Limit), nil
}

// exportCountSQL 返回导出截断计数的 SQL 与参数（最多数到 limit + 1）。
func exportCountSQL(tenantID uuid.UUID, q biz.ExportQuery, limit int) (string, []any, error) {
	where, args, err := exportWhere(tenantID, q)
	if err != nil {
		return "", nil, err
	}
	return "SELECT count(*) FROM (SELECT 1 FROM device d WHERE " + where + " LIMIT ?) t", append(args, limit+1), nil
}

// ListExport 实现 biz.ExportQueryRepo。
func (r *ExportQueryRepo) ListExport(ctx context.Context, tenantID uuid.UUID, q biz.ExportQuery,
) ([]*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	query, args, err := exportListSQL(tenantID, q)
	if err != nil {
		return nil, err
	}
	rows, err := nativeQuery(ctx, tx, query, args)
	if err != nil {
		return nil, wrap("读取导出的设备", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]*biz.Device, 0, q.Limit)
	for rows.Next() {
		var row deviceRow
		if err := tx.ScanRows(rows, &row); err != nil {
			return nil, wrap("读取导出的设备", err)
		}
		dv, err := deviceFromRow(&row)
		if err != nil {
			return nil, err
		}
		out = append(out, dv)
	}
	if err := rows.Err(); err != nil {
		return nil, wrap("读取导出的设备", err)
	}
	return out, nil
}

// CountExport 实现 biz.ExportQueryRepo。
func (r *ExportQueryRepo) CountExport(ctx context.Context, tenantID uuid.UUID, q biz.ExportQuery, limit int,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	query, args, err := exportCountSQL(tenantID, q, limit)
	if err != nil {
		return 0, err
	}
	rows, err := nativeQuery(ctx, tx, query, args)
	if err != nil {
		return 0, wrap("统计导出的设备", err)
	}
	defer func() { _ = rows.Close() }()
	var n int64
	if !rows.Next() {
		return 0, wrap("统计导出的设备", errors.Join(errors.New("计数没有返回行"), rows.Err()))
	}
	if err := rows.Scan(&n); err != nil {
		return 0, wrap("统计导出的设备", err)
	}
	return n, wrap("统计导出的设备", rows.Err())
}
