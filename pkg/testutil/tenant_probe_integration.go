//go:build integration

package testutil

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type tenantProbe struct {
	pool         *db.DB
	name, a, b   string
	cols         []tenantColumn
	read, update string
	canTransfer  bool
	writes       map[string]bool
	pid          int
}

func newTenantProbe(t *testing.T, pool *db.DB, name, tenant string) *tenantProbe {
	t.Helper()
	// 这个测试专用池只保留一个物理连接。每次检查服务端 PID，防止换连接掩盖会话污染。
	d, err := pool.Gorm().DB()
	require.NoError(t, err)
	d.SetMaxOpenConns(1)
	d.SetMaxIdleConns(1)
	cols := tenantColumns(t, pool, name)
	require.False(t, cols[0].Bypass, "%s 不应绕过 RLS", cols[0].Login)
	p := &tenantProbe{
		pool: pool, name: name, a: tenant, b: idgen.NewString(), cols: cols, writes: make(map[string]bool),
	}
	for i := range cols {
		c := &cols[i]
		if c.CanRead && p.read == "" {
			p.read = c.Name
		}
		if c.CanUpdate && p.update == "" && !c.Automatic {
			p.update = c.Name
		}
		if c.Name == "tenant_id" && c.CanUpdate {
			p.canTransfer = true
		}
		if c.CanInsert {
			p.writes[c.Name] = true
		}
	}
	return p
}

func (p *tenantProbe) backend(ctx context.Context) error {
	var pid int
	if err := p.pool.Conn(ctx).Raw("SELECT pg_backend_pid()").Row().Scan(&pid); err != nil {
		return err
	}
	if p.pid != 0 && p.pid != pid {
		return fmt.Errorf("租户切换未复用连接，PID %d 变为 %d", p.pid, pid)
	}
	p.pid = pid
	return nil
}

func (p *tenantProbe) statement(t *testing.T, tenant, query string, args ...any) (int64, error) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), tenant)
	var n int64
	err := p.pool.InTx(ctx, func(ctx context.Context) error {
		if err := p.backend(ctx); err != nil {
			return err
		}
		res := p.pool.Conn(ctx).Exec(query, args...)
		n = res.RowsAffected
		return res.Error
	})
	return n, err
}

func (p *tenantProbe) visibility(t *testing.T, tenant string, want int64) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), tenant)
	var n int64
	err := p.pool.InTx(ctx, func(ctx context.Context) error {
		if err := p.backend(ctx); err != nil {
			return err
		}
		return p.pool.Conn(ctx).Raw("SELECT count(*) FROM " + tenantTable(p.name)).Row().Scan(&n)
	})
	if p.read == "" {
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), "无读权限时应拒绝 %s", p.name)
		return
	}
	require.NoError(t, err)
	require.Equal(t, want, n, "省略租户谓词 %s / %s", p.cols[0].Login, p.name)
}

func (p *tenantProbe) positiveInsert(t *testing.T, row tenantInsert) {
	t.Helper()
	if !p.writes["tenant_id"] {
		return
	}
	rollback := errors.New("正向写入完成，回滚测试行")
	err := p.pool.InTx(db.WithTenant(t.Context(), p.a), func(ctx context.Context) error {
		res := p.pool.Conn(ctx).Exec(row.statement(p.name, p.writes))
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return fmt.Errorf("正向写入影响 %d 行", res.RowsAffected)
		}
		return rollback
	})
	require.Equal(t, rollback, err, "账号 %s 未能写入本租户合法记录", p.cols[0].Login)
}

func (p *tenantProbe) verify(t *testing.T, row tenantInsert) {
	t.Helper()
	p.visibility(t, p.a, 1)
	p.visibility(t, p.b, 0)
	insert := row.statement(p.name, p.writes)
	_, err := p.statement(t, p.b, insert)
	require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), "%s 错租户写入应先于唯一约束失败，实际 %v", p.name, err)
	col := "id"
	if p.update != "" {
		col = p.update
	}
	table := tenantTable(p.name)
	p.noMutation(t, "UPDATE "+table+" SET "+pgx.Identifier{col}.Sanitize()+"=DEFAULT", p.update != "")
	p.noMutation(t, "DELETE FROM "+table, p.cols[0].CanDelete)
	if p.canTransfer {
		// USING 决定哪些旧行可见，WITH CHECK 还必须拒绝把本租户的合法行转给其他租户。
		_, err = p.statement(t, p.a, "UPDATE "+table+" SET tenant_id=?", p.b)
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), "不能改写行归属 %s，实际 %v", p.name, err)
	}
	p.unscoped(t, insert)
	p.visibility(t, p.a, 1)
}

func (p *tenantProbe) noMutation(t *testing.T, query string, granted bool) {
	t.Helper()
	n, err := p.statement(t, p.b, query)
	if !granted {
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), "未获授权，SQL %s", query)
		return
	}
	require.NoError(t, err)
	require.Zero(t, n, "即使遗漏租户谓词也不能变更其他租户的行，SQL %s", query)
}

func (p *tenantProbe) unscoped(t *testing.T, insert string) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, p.backend(ctx))
	if p.read != "" || !p.writes["tenant_id"] {
		p.expectUnscopedError(t, "SELECT count(*) FROM "+tenantTable(p.name), p.read != "")
	}
	if p.writes["tenant_id"] {
		p.expectUnscopedError(t, insert, true)
	}
}

func (p *tenantProbe) expectUnscopedError(t *testing.T, query string, granted bool) {
	t.Helper()
	err := p.pool.Conn(t.Context()).Exec(query).Error
	// 同一会话上 SET LOCAL 结束后恢复成空串，首次使用前则可能根本没有该参数。
	valid := []string{"22P02", "42704"}
	if !granted {
		// 未授权时，优化器可能先计算策略中的 UUID 转换，也可能直接拒绝列权限。
		valid = append(valid, db.SQLStateInsufficientPriv)
	}
	require.Contains(t, valid, db.SQLState(err), "未设置租户应拒绝 SQL，实际 %v", err)
}

func (s *TenantIsolation) checkPlatform(t *testing.T, name string) {
	t.Helper()
	cols := tenantColumns(t, s.Platform, name)
	var actual []string
	var hidden string
	for i := range cols {
		c := &cols[i]
		require.False(t, c.CanUpdate || c.CanInsert || c.CanDelete || c.CanTruncate,
			"平台角色不应有写权限 %s.%s", name, c.Name)
		if c.CanRead {
			actual = append(actual, c.Name)
		} else {
			hidden = c.Name
		}
	}
	allowed := strings.FieldsFunc(s.PlatformColumns[name], func(r rune) bool { return r == ',' || r == ' ' })
	require.ElementsMatch(t, allowed, actual, "%s 的实授平台列", name)
	if len(actual) > 0 {
		var n int
		err := s.Platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
			return s.Platform.Conn(ctx).Raw("SELECT count(*) FROM " + tenantTable(name)).Row().Scan(&n)
		}, db.ReadOnly())
		require.NoError(t, err)
		require.Positive(t, n)
	}
	if hidden != "" {
		err := s.Platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
			q := "SELECT " + pgx.Identifier{hidden}.Sanitize() + " FROM " + tenantTable(name)
			return s.Platform.Conn(ctx).Exec(q).Error
		}, db.ReadOnly())
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), "平台越界列 %s.%s", name, hidden)
	}
}
