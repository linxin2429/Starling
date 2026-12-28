//go:build integration

package data_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 规模与设计上限一致：每租户 5000 个部门（50 个根，各 99 个下级），20000 个用户均匀分布在全部部门。
const (
	planRoots        = 50
	planChildrenEach = 99
	planUsers        = 20000
)

// planNode 是 EXPLAIN (FORMAT JSON) 的计划节点（只取断言用到的字段）。
type planNode struct {
	NodeType  string     `json:"Node Type"`
	Relation  string     `json:"Relation Name"`
	IndexName string     `json:"Index Name"`
	IndexCond string     `json:"Index Cond"`
	Plans     []planNode `json:"Plans"`
}

func (n planNode) walk(fn func(planNode)) {
	fn(n)
	for _, c := range n.Plans {
		c.walk(fn)
	}
}

// capturedQuery 是 GORM 实际发出的语句与参数。
type capturedQuery struct {
	sql  string
	vars []any
}

// 子树条件在 RLS 下仍走 (tenant_id, path) 索引的区间扫描：以应用账号执行 ListUsers / CountUsers 实际发出的语句的
// EXPLAIN，断言 department 的扫描以 path >= b.lo AND path < b.hi 为索引条件，没有对 department 的整表扫描。
// 区间边界若内联为 left(path, -1) || '0'（非 leakproof 函数），只能逐行过滤，本测试失败。
func TestUserRepoSubtreeUsesPathIndex(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	roots := seedUserPlan(t, u)
	perRoot := planUsers / planRoots

	var captured []capturedQuery
	cb := u.d.App.Gorm().Callback().Query()
	require.NoError(t, cb.After("gorm:query").Register("iam_test:capture", func(tx *gorm.DB) {
		if tx.Statement.Table == "iam_user" {
			captured = append(captured, capturedQuery{tx.Statement.SQL.String(), slices.Clone(tx.Statement.Vars)})
		}
	}))
	t.Cleanup(func() { assert.NoError(t, cb.Remove("iam_test:capture")) })

	cases := []struct {
		name  string
		roots []uuid.UUID
	}{
		{"一个根", roots[:1]},
		{"全部根", roots},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scope := biz.OrgScope{SubtreeRoots: c.roots}
			require.NoError(t, u.run(ctx, func(ctx context.Context) error {
				captured = nil
				list, err := u.repo.ListUsers(ctx, u.tenant, listing.Query{Page: listing.Page{Limit: 50}}, scope)
				require.NoError(t, err)
				assert.Len(t, list, 50)
				n, err := u.repo.CountUsers(ctx, u.tenant, nil, scope)
				require.NoError(t, err)
				assert.Equal(t, int64(perRoot*len(c.roots)), n)
				require.Len(t, captured, 2, "ListUsers 与 CountUsers 各一条语句")

				for _, q := range captured {
					root := explainJSON(ctx, t, u, q)
					var usesIndex bool
					root.walk(func(n planNode) {
						assert.False(t, n.NodeType == "Seq Scan" && n.Relation == "department", "department 不应整表扫描")
						if n.IndexName == "idx_department_tenant_id_path" &&
							strings.Contains(n.IndexCond, "path >= b.lo") && strings.Contains(n.IndexCond, "path < b.hi") {
							usesIndex = true
						}
					})
					assert.True(t, usesIndex, "子树区间应作为 idx_department_tenant_id_path 的索引条件：%s", q.sql)
					t.Logf("EXPLAIN (ANALYZE, BUFFERS) %s\n%s", q.sql, explainText(ctx, t, u, q))
				}
				return nil
			}))
		})
	}
}

// explainQuery 在 ctx 的事务（应用账号，已设置租户）内对 q 执行 EXPLAIN (opts)，返回各输出行。q 的占位符已是
// $n 形式，直接交给事务连接执行，参数与 GORM 发出时相同。
func explainQuery(ctx context.Context, t *testing.T, u *userEnv, opts string, q capturedQuery) []string {
	t.Helper()
	tx, ok := u.d.App.Tx(ctx)
	require.True(t, ok)
	rows, err := tx.Statement.ConnPool.QueryContext(ctx, "EXPLAIN ("+opts+") "+q.sql, q.vars...)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var out []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		out = append(out, line)
	}
	require.NoError(t, rows.Err())
	return out
}

func explainJSON(ctx context.Context, t *testing.T, u *userEnv, q capturedQuery) planNode {
	t.Helper()
	var plans []struct {
		Plan planNode `json:"Plan"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.Join(explainQuery(ctx, t, u, "FORMAT JSON", q), "")), &plans))
	require.Len(t, plans, 1)
	return plans[0].Plan
}

func explainText(ctx context.Context, t *testing.T, u *userEnv, q capturedQuery) string {
	t.Helper()
	return strings.Join(explainQuery(ctx, t, u, "ANALYZE, BUFFERS", q), "\n")
}

// seedUserPlan 写入部门与用户目录的上限规模夹具，供 RLS 下的查询计划测试共用。
func seedUserPlan(t *testing.T, u *userEnv) []uuid.UUID {
	t.Helper()
	ctx := t.Context()
	seed := u.tenant.String()
	// 部门与用户 ID 由 md5(种子/根序号/下级序号) 确定，路径段即 ID 的紧凑十六进制；下级序号 0 为根部门。
	u.exec(t, `INSERT INTO department (id, tenant_id, parent_id, display_name, path, depth, created_by, updated_by)
SELECT md5(s.v || '/' || r || '/' || c)::uuid, s.t,
  CASE WHEN c = 0 THEN NULL ELSE md5(s.v || '/' || r || '/0')::uuid END,
  'd' || r || '-' || c,
  '/' || md5(s.v || '/' || r || '/0') || '/' || CASE WHEN c = 0 THEN '' ELSE md5(s.v || '/' || r || '/' || c) || '/' END,
  CASE WHEN c = 0 THEN 1 ELSE 2 END, 's', 's'
FROM (SELECT ?::uuid AS t, ?::text AS v) AS s, generate_series(1, ?) AS r, generate_series(0, ?) AS c`,
		u.tenant, seed, planRoots, planChildrenEach)
	u.exec(t, `INSERT INTO iam_user (id, tenant_id, username, department_id, password_hash, password_updated_at,
  created_by, updated_by)
SELECT md5(s.v || '/u/' || g)::uuid, s.t, 'u' || g,
  md5(s.v || '/' || (g / (? + 1) % ? + 1) || '/' || (g % (? + 1)))::uuid, 'h', now(), 's', 's'
FROM (SELECT ?::uuid AS t, ?::text AS v) AS s, generate_series(1, ?) AS g`,
		planChildrenEach, planRoots, planChildrenEach, u.tenant, seed, planUsers)
	require.NoError(t, u.d.Migrator.Gorm().WithContext(ctx).Exec("ANALYZE department, iam_user").Error)

	var roots []uuid.UUID
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		return u.d.App.Conn(ctx).Table("department").Where("depth = 1").Order("path").Pluck("id", &roots).Error
	}))
	require.Len(t, roots, planRoots)

	return roots
}
