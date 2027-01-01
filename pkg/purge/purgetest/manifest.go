//go:build integration

// Package purgetest 在一次性 PostgreSQL 库中核实清单、清理权限和租户隔离。
package purgetest

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/purge/internal/pgbatch"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// Database 只由 New 创建。注入样本需要去掉 CHECK，严禁传入保留数据的库。
type Database struct {
	*testutil.Database
	admin *pgx.Conn
	cfg   db.Config
}

// New 创建独占的一次性库和不共享任何角色的登录身份。
func New(t *testing.T) *Database {
	t.Helper()
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	cfg := db.DefaultMigrateConfig("purgetest")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	return &Database{d, admin, cfg}
}

// Role 提供部分服务迁移要求的额外授权目标。
func (d *Database) Role(t *testing.T, name string) string {
	t.Helper()
	_, err := d.admin.Exec(t.Context(), "CREATE ROLE "+pgx.Identifier{name}.Sanitize()+" NOLOGIN")
	require.NoError(t, err)
	return name
}

// Migrate 运行真实迁移。在再次同步前故意加入整表和列级越权，检查它们均被收回。
func (d *Database) Migrate(t *testing.T, files fs.FS, extra []*goose.Migration, raw string) {
	t.Helper()
	m, err := db.OpenMigrator(d.cfg, files, db.WithGoMigrations(extra...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	err = m.Run(t.Context(), []string{db.MigrateUp})
	require.NoError(t, m.Close())
	require.NoError(t, err)
	require.NoError(t, purge.SyncGrants(t.Context(), d.cfg, d.AppRole(), raw))
	_, err = d.admin.Exec(t.Context(), "GRANT DELETE, SELECT (version_id) ON goose_db_version TO "+d.PurgeRole())
	require.NoError(t, err)
	require.NoError(t, purge.SyncGrants(t.Context(), d.cfg, d.AppRole(), raw))
}

// AssertManifest 核对真实主键、分区、列类型和授权，并逐表执行通用删除。
func AssertManifest(t *testing.T, d *Database, m purge.Manifest) {
	t.Helper()
	ctx := t.Context()
	tables := catalog(t, d)
	names := make([]string, 0, len(m.Tables))
	for i := range m.Tables {
		names = append(names, m.Tables[i].Name)
	}
	require.ElementsMatch(t, names, slices.Collect(maps.Keys(tables)))
	cfg := db.DefaultConfig("purgetest")
	cfg.DSN, cfg.Password = d.PurgeDSN, d.Password
	pool, err := db.Open(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	for i := range m.Tables {
		entry := &m.Tables[i]
		t.Run(entry.Name, func(t *testing.T) {
			spec := tables[entry.Name]
			checkTable(t, entry, spec)
			if entry.Tenant.Action != purge.ActionNone {
				probe(t, d, pool, entry, spec)
			}
		})
	}
}

type column struct {
	Name, Kind                                                       string
	Required, Automatic, Read, Write, Delete, Truncate, PartitionKey bool
	Position                                                         int
}

type relation struct {
	Columns []column
	Checks  []string
}

func catalog(t *testing.T, d *Database) map[string]*relation {
	t.Helper()
	const query = `SELECT c.relname,a.attname,ty.typname,a.attnotnull,
 a.attgenerated<>'' OR a.attidentity<>'',
 has_column_privilege($1::name,c.oid,a.attnum,'SELECT'),
 has_column_privilege($1::name,c.oid,a.attnum,'INSERT,UPDATE'),
 has_table_privilege($1::name,c.oid,'DELETE'),has_table_privilege($1::name,c.oid,'TRUNCATE'),
 COALESCE(a.attnum=ANY(p.partattrs),false),COALESCE(array_position(k.conkey,a.attnum),0)
 FROM pg_catalog.pg_class c
 JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
 JOIN pg_catalog.pg_type ty ON ty.oid=a.atttypid
 LEFT JOIN pg_catalog.pg_constraint k ON k.conrelid=c.oid AND k.contype='p'
 LEFT JOIN pg_catalog.pg_partitioned_table p ON p.partrelid=c.oid
 WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p') AND NOT c.relispartition
 ORDER BY c.relname,a.attnum`
	rows, err := d.admin.Query(t.Context(), query, d.PurgeRole())
	require.NoError(t, err)
	defer rows.Close()
	tables := map[string]*relation{}
	for rows.Next() {
		var name string
		var c column
		require.NoError(t, rows.Scan(&name, &c.Name, &c.Kind, &c.Required, &c.Automatic,
			&c.Read, &c.Write, &c.Delete, &c.Truncate, &c.PartitionKey, &c.Position))
		if tables[name] == nil {
			tables[name] = &relation{}
		}
		tables[name].Columns = append(tables[name].Columns, c)
	}
	require.NoError(t, rows.Err())
	checks, err := d.admin.Query(t.Context(), `SELECT c.relname,k.conname FROM pg_catalog.pg_constraint k
 JOIN pg_catalog.pg_class c ON c.oid=k.conrelid
 WHERE c.relnamespace='public'::regnamespace AND k.contype='c' AND NOT c.relispartition`)
	require.NoError(t, err)
	defer checks.Close()
	for checks.Next() {
		var name, key string
		require.NoError(t, checks.Scan(&name, &key))
		tables[name].Checks = append(tables[name].Checks, key)
	}
	require.NoError(t, checks.Err())
	return tables
}

func checkTable(t *testing.T, e *purge.Table, spec *relation) {
	t.Helper()
	key := make([]string, len(e.Key))
	kinds := map[string]string{}
	read := e.ReadColumns()
	for _, c := range spec.Columns {
		kinds[c.Name] = c.Kind
		if c.Position > 0 {
			require.LessOrEqual(t, c.Position, len(key), c.Name)
			key[c.Position-1] = c.Name
		}
		if c.PartitionKey {
			require.Equal(t, 2, c.Position, c.Name)
		}
		require.Equal(t, e.Deletable(), c.Delete, c.Name)
		require.Equal(t, slices.Contains(read, c.Name), c.Read, c.Name)
		require.False(t, c.Truncate || c.Write, c.Name)
	}
	require.Equal(t, e.Key, key)
	if e.Tenant.Action != purge.ActionNone {
		require.Equal(t, "uuid", kinds[key[0]], key[0])
	}
	for _, name := range []string{e.TenantColumn, e.DeviceColumn, e.ProductColumn} {
		if name != "" {
			require.Equal(t, "uuid", kinds[name], name)
		}
	}
}

func probe(t *testing.T, d *Database, pool *db.DB, e *purge.Table, spec *relation) {
	t.Helper()
	a, b := idgen.New(), idgen.New()
	seed(t, d, e, spec, a, b)
	if e.Tenant.Action == purge.ActionDelete {
		require.NoError(t, removeTenant(t.Context(), pool, e, a, b))
	}
	var na, nb int
	query := fmt.Sprintf("SELECT count(*) FILTER (WHERE %[1]s=$1),count(*) FILTER (WHERE %[1]s=$2) FROM %[2]s",
		e.TenantColumn, e.Name)
	require.NoError(t, d.admin.QueryRow(t.Context(), query, a, b).Scan(&na, &nb))
	require.Equal(t, 1, nb)
	if e.Tenant.Action == purge.ActionDelete {
		require.Zero(t, na)
	} else {
		require.Equal(t, 1, na)
	}
}

func removeTenant(ctx context.Context, pool *db.DB, e *purge.Table, a, b uuid.UUID) error {
	return pool.InTx(db.WithTenant(ctx, a.String()), func(ctx context.Context) error {
		tx := pool.Conn(ctx)
		// 直接尝试访问另一租户，核对读和删两种策略均受 RLS 限制。
		var visible bool
		read := "SELECT EXISTS(SELECT 1 FROM " + e.Name + " WHERE " + e.TenantColumn + "=?)"
		if err := tx.Raw(read, b).Scan(&visible).Error; err != nil {
			return err
		}
		if visible {
			return fmt.Errorf("%s: 能跨租户读取", e.Name)
		}
		remove := tx.Exec("DELETE FROM "+e.Name+" WHERE "+e.TenantColumn+"=?", b)
		if remove.Error != nil {
			return remove.Error
		}
		if remove.RowsAffected != 0 {
			return fmt.Errorf("%s: 能跨租户删除", e.Name)
		}
		target := pgbatch.Target{Table: e.Name, TenantColumn: e.TenantColumn, Key: e.Key, Tenant: a}
		result, err := pgbatch.Delete(tx, target, 1000)
		if err != nil {
			return err
		}
		if result.Deleted != 1 {
			return fmt.Errorf("%s: 删除 %d 行", e.Name, result.Deleted)
		}
		return nil
	})
}

func seed(t *testing.T, d *Database, e *purge.Table, spec *relation, a, b uuid.UUID) {
	t.Helper()
	var stmt strings.Builder
	for _, name := range spec.Checks {
		fmt.Fprintf(&stmt, "ALTER TABLE %s DROP CONSTRAINT %s;", e.Name, pgx.Identifier{name}.Sanitize())
	}
	var fields, values []string
	for _, c := range spec.Columns {
		if c.PartitionKey {
			fmt.Fprintf(&stmt, "CREATE TABLE sample_%[1]s PARTITION OF %[1]s DEFAULT;", e.Name)
		}
		if c.Automatic || !c.Required && c.Name != e.TenantColumn {
			continue
		}
		fields = append(fields, pgx.Identifier{c.Name}.Sanitize())
		if c.Name == e.TenantColumn {
			values = append(values, "tenant")
		} else {
			values = append(values, sample(t, c.Kind))
		}
	}
	fmt.Fprintf(&stmt, "INSERT INTO %s (%s) SELECT %s FROM "+
		"(VALUES ('%s'::uuid, 'a'),('%s'::uuid, 'b')) v(tenant,token);",
		e.Name, strings.Join(fields, ","), strings.Join(values, ","), a, b)
	_, err := d.admin.Exec(t.Context(), stmt.String())
	require.NoError(t, err)
}

func sample(t *testing.T, kind string) string {
	t.Helper()
	switch kind {
	case "uuid":
		return "gen_random_uuid()"
	case "timestamptz", "timestamp", "date", "time", "timetz":
		return "now()::" + kind
	case "int2", "int4", "int8", "numeric", "float4", "float8":
		return "1"
	case "varchar", "bpchar", "text":
		return "token"
	case "bool":
		return "false"
	case "bytea":
		return "uuid_send(gen_random_uuid())"
	case "json", "jsonb":
		return "'{}'::" + kind
	case "inet", "cidr":
		return "'127.0.0.1'::" + kind
	}
	if strings.HasPrefix(kind, "_") {
		return "'{}'::" + kind[1:] + "[]"
	}
	t.Fatalf("未知列类型 %s", kind)
	return ""
}
