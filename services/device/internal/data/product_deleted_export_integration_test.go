//go:build integration

package data

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
)

// 本文件把产品删除处理的两条设备表查询暴露给外部测试包（data_test）的集成测试，用于记录 EXPLAIN（PG-37），只在
// -tags integration 的测试中编译。

// ExplainProductDeleted 在 pool 的租户读写事务内（窗口查询带 FOR UPDATE，不能在只读事务中执行）对窗口加锁查询与保留设备
// 计数执行 EXPLAIN (ANALYZE, BUFFERS)，返回两段计划文本。
func ExplainProductDeleted(ctx context.Context, pool *db.DB, tenantID, productID uuid.UUID, since time.Time, limit int,
) (window, retained string, err error) {
	windowSQL := "SELECT " + deviceSelectColumns + deviceFrom + lockWindowDevicesSQL
	err = pool.InTx(db.WithTenant(ctx, tenantID.String()), func(ctx context.Context) error {
		tx, ok := pool.Tx(ctx)
		if !ok {
			return errNotInTx
		}
		var err error
		window, err = explainPlan(ctx, tx, windowSQL, []any{tenantID, tenantID, productID, since.UTC(), limit})
		if err != nil {
			return err
		}
		retained, err = explainPlan(ctx, tx, countRetainedDevicesSQL, []any{tenantID, productID, since.UTC()})
		return err
	})
	return window, retained, err
}

// explainPlan 在事务 tx 内执行 EXPLAIN (ANALYZE, BUFFERS)，返回计划文本。
func explainPlan(ctx context.Context, tx *gorm.DB, query string, args []any) (string, error) {
	rows, err := nativeQuery(ctx, tx, "EXPLAIN (ANALYZE, BUFFERS) "+query, args)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return "", err
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return strings.Join(lines, "\n"), nil
}
