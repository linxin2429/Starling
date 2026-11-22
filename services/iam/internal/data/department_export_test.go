package data

import "github.com/google/uuid"

// 供外部测试包（data_test）对部门的区间查询执行 EXPLAIN，断言走 idx_department_tenant_id_path。

// SubtreeMaxDepthSQL 是 SubtreeMaxDepth 的查询（参数：租户、下界、上界）。
const SubtreeMaxDepthSQL = subtreeMaxDepthSQL

// ExpandSubtreesQuery 返回 ExpandSubtrees 对给定根 path 执行的查询与参数。
func ExpandSubtreesQuery(tenantID uuid.UUID, paths []string, limit int) (string, []any) {
	return expandSubtreesQuery(tenantID, paths, limit)
}
