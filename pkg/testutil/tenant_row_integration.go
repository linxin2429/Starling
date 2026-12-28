//go:build integration

package testutil

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type tenantColumn struct {
	Name, Kind, Login                                     string
	Required, HasDefault, Automatic, Safe, Owns, Bypass   bool
	CanRead, CanInsert, CanUpdate, CanDelete, CanTruncate bool
}

func tenantColumns(t *testing.T, pool *db.DB, name string) []tenantColumn {
	t.Helper()
	const query = `SELECT a.attname AS name,ty.typname AS kind,current_user AS login,
 a.attnotnull AS required,a.atthasdef AS has_default,
 (a.attgenerated<>'' OR a.attidentity<>'') AS automatic,
 (c.relrowsecurity AND c.relforcerowsecurity) AS safe,c.relowner=u.oid AS owns,
 (u.rolbypassrls OR u.rolsuper) AS bypass,
 has_column_privilege(c.oid,a.attnum,'SELECT') AS can_read,
 has_column_privilege(c.oid,a.attnum,'INSERT') AS can_insert,
 has_column_privilege(c.oid,a.attnum,'UPDATE') AS can_update,
 has_table_privilege(c.oid,'DELETE') AS can_delete,
 has_table_privilege(c.oid,'TRUNCATE') AS can_truncate
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
 JOIN pg_catalog.pg_type ty ON ty.oid=a.atttypid
 JOIN pg_catalog.pg_roles u ON u.rolname=current_user
 WHERE c.relnamespace='public'::regnamespace AND c.relname=? AND c.relkind IN ('r','p')
 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`
	var cols []tenantColumn
	require.NoError(t, pool.Conn(t.Context()).Raw(query, name).Scan(&cols).Error)
	require.NotEmpty(t, cols, name)
	require.True(t, cols[0].Safe, "%s 缺少 ENABLE 或 FORCE RLS", name)
	return cols
}

func tenantTable(name string) string {
	return pgx.Identifier{"public", name}.Sanitize()
}

type tenantInsert struct {
	names, values []string
}

func (r tenantInsert) statement(name string, allowed map[string]bool) string {
	var cols, values []string
	for i, k := range r.names {
		if allowed != nil && !allowed[k] {
			continue
		}
		cols = append(cols, pgx.Identifier{k}.Sanitize())
		values = append(values, r.values[i])
	}
	if len(cols) == 0 {
		return "INSERT INTO " + tenantTable(name) + " DEFAULT VALUES"
	}
	return "INSERT INTO " + tenantTable(name) + " (" + strings.Join(cols, ",") +
		") VALUES (" + strings.Join(values, ",") + ")"
}

func (s *TenantIsolation) row(t *testing.T, name string, cols []tenantColumn) tenantInsert {
	t.Helper()
	custom := s.Tables[name]
	for k := range custom {
		require.True(t, slices.ContainsFunc(cols, func(c tenantColumn) bool { return c.Name == k && !c.Automatic }),
			"未知或不可写的样本列 %s", k)
	}
	replace := strings.NewReplacer("$id", uuidSQL(), "$tenant", "'"+s.TenantID+"'::uuid",
		"$now", "'"+s.Now.UTC().Format(time.RFC3339Nano)+"'::timestamptz")
	var row tenantInsert
	for i := range cols {
		c := &cols[i]
		if c.Automatic {
			continue
		}
		value := s.expression(t, custom, c)
		if value == "" {
			continue
		}
		require.NotContains(t, value, ";", "仅接受单个 SQL 值表达式")
		row.names = append(row.names, c.Name)
		row.values = append(row.values, replace.Replace(value))
	}
	return row
}

func (s *TenantIsolation) expression(t *testing.T, custom TenantRow, c *tenantColumn) string {
	t.Helper()
	if v, ok := custom[c.Name]; ok {
		require.NotEmpty(t, v, c.Name)
		return v
	}
	if v, ok := s.Defaults[c.Name]; ok {
		return v
	}
	switch c.Name {
	case "tenant_id":
		return "$tenant"
	case "id":
		return "$id"
	}
	if c.HasDefault || !c.Required {
		return ""
	}
	if c.Name == "created_by" || c.Name == "updated_by" {
		return "'system:test'"
	}
	return tenantValue(t, c)
}

func uuidSQL() string { return "'" + idgen.NewString() + "'::uuid" }

func tenantValue(t *testing.T, c *tenantColumn) string {
	t.Helper()
	switch c.Kind {
	case "uuid":
		return uuidSQL()
	case "timestamptz", "timestamp", "date", "time", "timetz":
		return "$now"
	case "int2", "int4", "int8", "numeric", "float4", "float8":
		return "1"
	case "varchar", "bpchar", "text":
		return "'x'"
	case "bool":
		return "false"
	case "bytea":
		return "decode(repeat('ab',32),'hex')"
	case "json", "jsonb":
		return "'{}'"
	case "inet", "cidr":
		return "'127.0.0.1'"
	}
	if strings.HasPrefix(c.Kind, "_") {
		return "'{}'"
	}
	t.Fatalf("请提供 %s (%s) 的合法 SQL 值表达式", c.Name, c.Kind)
	return ""
}
