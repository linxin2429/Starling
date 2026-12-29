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

// ExplainProductDeleted 在租户读写事务内记录窗口加锁、空批复核与保留设备计数的实际计划（PG-37）。
func ExplainProductDeleted(ctx context.Context, pool *db.DB, tenantID, productID uuid.UUID, since time.Time, limit int,
) (window, remaining, retained string, err error) {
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
		remaining, err = explainPlan(ctx, tx, hasWindowDevicesSQL, []any{tenantID, productID, since.UTC()})
		if err != nil {
			return err
		}
		retained, err = explainPlan(ctx, tx, countRetainedDevicesSQL, []any{tenantID, productID, since.UTC()})
		return err
	})
	return window, remaining, retained, err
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
