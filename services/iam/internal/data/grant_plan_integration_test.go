//go:build integration

package data_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
)

// 应用账号、真实 RLS 上下文。复用组织上限夹具核对实际发出的收件人、主体与登录日志查询的索引条件。
func TestReviewQueryPlans(t *testing.T) {
	u := newUserEnv(t)
	roots := seedUserPlan(t, u)
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		var protected bool
		err := u.d.App.Conn(ctx).Raw(`SELECT row_security_active('iam_user') AND row_security_active('department')
 AND row_security_active('login_log')`).Row().Scan(&protected)
		require.NoError(t, err)
		require.True(t, protected, "查询计划必须使用启用 RLS 的应用账号")
		return nil
	}))
	start := clock.Real().Now().UTC().Truncate(time.Hour)
	u.exec(t, `INSERT INTO login_log
 (id, created_at, tenant_id, username, event, result, failure_reason, created_by, updated_by)
 SELECT gen_random_uuid(), ?::timestamptz + (g % 3600) * interval '1 second', ?, 'fixture',
  'login','failed','bad_credentials','s','s' FROM generate_series(1,60000) g`, start, u.tenant)
	require.NoError(t, u.d.Migrator.Gorm().WithContext(t.Context()).Exec("ANALYZE login_log").Error)
	captured := capturePlanQueries(t, u)
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		repo := data.NewGrantRepo(u.data)
		recipients, err := repo.MatchRecipients(ctx, u.tenant, []biz.RecipientSelector{
			{Kind: biz.RecipientDepartment, ID: roots[0], IncludeDescendants: true},
			{Kind: biz.RecipientDepartment, ID: roots[0]},
		})
		require.NoError(t, err)
		require.Len(t, recipients, planUsers/planRoots)
		ids := make([]uuid.UUID, 100)
		for i := range ids {
			ids[i] = recipients[i].UserID
		}
		m, err := repo.ReadGrants(ctx, u.tenant, biz.GrantIDs{Users: ids, SelfOnly: true})
		require.NoError(t, err)
		require.Len(t, m.Identities, len(ids))
		contacts, err := repo.RecipientContacts(ctx, u.tenant, ids, biz.RecipientEmail)
		require.NoError(t, err)
		require.Len(t, contacts, len(ids))
		n, err := data.NewSecuritySampleRepo(u.data).CountLoginFailures(ctx, u.tenant, start, start.Add(time.Minute))
		require.NoError(t, err)
		assert.Positive(t, n)
		require.Len(t, *captured, 4)
		for _, q := range *captured {
			assertIndexedReviewPlan(ctx, t, u, q)
		}
		return nil
	}))
}

func capturePlanQueries(t *testing.T, u *userEnv) *[]capturedQuery {
	t.Helper()
	var queries []capturedQuery
	save := func(tx *gorm.DB) {
		queries = append(queries, capturedQuery{tx.Statement.SQL.String(), slices.Clone(tx.Statement.Vars)})
	}
	const key = "iam_test:capture_review"
	cb := u.d.App.Gorm().Callback()
	require.NoError(t, cb.Query().After("gorm:query").Register(key, save))
	require.NoError(t, cb.Row().After("gorm:row").Register(key, save))
	t.Cleanup(func() {
		assert.NoError(t, cb.Query().Remove(key))
		assert.NoError(t, cb.Row().Remove(key))
	})
	return &queries
}

func assertIndexedReviewPlan(ctx context.Context, t *testing.T, u *userEnv, q capturedQuery) {
	t.Helper()
	root := explainJSON(ctx, t, u, q)
	t.Logf("EXPLAIN (ANALYZE, BUFFERS) %s\n%s", q.sql, explainText(ctx, t, u, q))
	want := "id = ANY"
	switch {
	case strings.Contains(q.sql, "bounds AS MATERIALIZED"):
		want = "path >= b.lo"
	case strings.Contains(q.sql, "login_log"):
		want = "created_at >="
	}
	var found bool
	root.walk(func(n planNode) {
		if strings.Contains(n.IndexCond, want) {
			found = true
		}
	})
	assert.True(t, found, "应使用索引条件 %q", want)
}
