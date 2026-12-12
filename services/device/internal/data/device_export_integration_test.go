//go:build integration

package data

import (
	"context"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件把设备范围查询的 SQL 组装暴露给外部测试包（data_test）的集成测试，用于记录 EXPLAIN（第 8.6 节），只在
// -tags integration 的测试中编译。

// ExplainDeviceList 在 pool 的租户只读事务内对列表查询执行 EXPLAIN (ANALYZE, BUFFERS)，返回计划文本。
func ExplainDeviceList(ctx context.Context, pool *db.DB, tenantID uuid.UUID, q biz.DeviceQuery) (string, error) {
	query, args, err := listSQL(tenantID, q)
	if err != nil {
		return "", err
	}
	return explain(ctx, pool, tenantID, query, args)
}

// ExplainDeviceCount 对截断计数执行 EXPLAIN (ANALYZE, BUFFERS)。
func ExplainDeviceCount(ctx context.Context, pool *db.DB, tenantID uuid.UUID, filter *biz.DeviceFilter,
	scope authz.ScopeFilter, limit int,
) (string, error) {
	query, args, err := countSQL(tenantID, filter, scope, limit)
	if err != nil {
		return "", err
	}
	return explain(ctx, pool, tenantID, query, args)
}

// ExplainSQL 对任意只读 SQL（? 占位符）执行 EXPLAIN (ANALYZE, BUFFERS)。
func ExplainSQL(ctx context.Context, pool *db.DB, tenantID uuid.UUID, query string, args ...any) (string, error) {
	return explain(ctx, pool, tenantID, query, args)
}

func explain(ctx context.Context, pool *db.DB, tenantID uuid.UUID, query string, args []any) (string, error) {
	var lines []string
	err := pool.InTx(db.WithTenant(ctx, tenantID.String()), func(ctx context.Context) error {
		tx, ok := pool.Tx(ctx)
		if !ok {
			return errNotInTx
		}
		rows, err := nativeQuery(ctx, tx, "EXPLAIN (ANALYZE, BUFFERS) "+query, args)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			lines = append(lines, line)
		}
		return rows.Err()
	}, db.ReadOnly())
	return strings.Join(lines, "\n"), err
}
