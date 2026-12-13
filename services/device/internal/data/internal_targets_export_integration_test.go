//go:build integration

package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 本文件把设备集合解析的 SQL 组装暴露给外部测试包（data_test）的集成测试，用于记录第 8.6 节的 EXPLAIN，只在
// -tags integration 的测试中编译。

// ExplainTargets 对 DSL 目标与动态分组的一页执行 EXPLAIN (ANALYZE, BUFFERS)。
func ExplainTargets(ctx context.Context, pool *db.DB, tenantID uuid.UUID, filter *biz.DeviceFilter,
	scope authz.ScopeFilter, after *biz.DeviceCursor, limit int32,
) (string, error) {
	query, args, err := targetsSQL(tenantID, filter, scope, after, limit)
	if err != nil {
		return "", err
	}
	return explain(ctx, pool, tenantID, query, args)
}

// ExplainGroupMembers 对静态分组目标的一页执行 EXPLAIN (ANALYZE, BUFFERS)。
func ExplainGroupMembers(ctx context.Context, pool *db.DB, tenantID, groupID uuid.UUID, scope authz.ScopeFilter,
	after uuid.UUID, limit int32,
) (string, error) {
	query, args, err := memberTargetsSQL(tenantID, groupID, scope, after, limit)
	if err != nil {
		return "", err
	}
	return explain(ctx, pool, tenantID, query, args)
}

// ExplainTargetIDs 对设备 ID 列表目标的一页执行 EXPLAIN (ANALYZE, BUFFERS)。
func ExplainTargetIDs(ctx context.Context, pool *db.DB, tenantID uuid.UUID, ids []uuid.UUID, scope authz.ScopeFilter,
) (string, error) {
	query, args, err := idTargetsSQL(tenantID, ids, scope)
	if err != nil {
		return "", err
	}
	return explain(ctx, pool, tenantID, query, args)
}

// ExplainTargetNames 对设备名列表目标的一页执行 EXPLAIN (ANALYZE, BUFFERS)。
func ExplainTargetNames(ctx context.Context, pool *db.DB, tenantID, productID uuid.UUID, names []string,
	scope authz.ScopeFilter,
) (string, error) {
	query, args, err := nameTargetsSQL(tenantID, productID, names, scope)
	if err != nil {
		return "", err
	}
	return explain(ctx, pool, tenantID, query, args)
}
