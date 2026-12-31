package migrations

import (
	"context"
	"database/sql"
	_ "embed" // 内嵌 PG-55 单语句模板
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
)

// 旧库的月份由保留期和建库时间决定。按 PG-54、PG-55 逐张装配独立 SQL，
// goose 持有迁移锁，分区表名仅取自核对过的公开 schema。

//go:embed partition/20261231061608_create_audit_index.sql
var createAuditIndex string

//go:embed partition/20261231061608_drop_invalid.sql
var dropInvalidIndex string

//go:embed partition/20261231061608_attach_audit_index.sql
var attachAuditIndex string

//go:embed 20261231061606_index_role_source.sql
var roleSourceIndex string

func auditPartitions(roles Roles) *goose.Migration {
	return goose.NewGoMigration(versionAuditPartitions, &goose.GoFunc{
		RunDB: func(ctx context.Context, pool *sql.DB) error {
			if err := ensureRoleSource(ctx, pool); err != nil {
				return fmt.Errorf("migrations: idx_role_binding_source: %w", err)
			}
			if err := indexAuditLogs(ctx, pool, roles.App); err != nil {
				return fmt.Errorf("migrations: 审计分区索引: %w", err)
			}
			return nil
		},
	}, nil) // 回退父索引时会一同删除挂载的子索引。
}

type indexSpec struct {
	name, table, keys, predicate string
}

// pg_get_indexdef 的逐列形式不含方向，也会返回 INCLUDE 列。只接受这次迁移定义的
// 普通 B-tree、默认操作符类与排序，且不能已挂在另一棵索引树下。
func (s indexSpec) state(ctx context.Context, pool *sql.DB) (exists, valid bool, err error) {
	const check = `SELECT i.indisvalid,
   i.indrelid=to_regclass($2) AND am.amname='btree' AND i.indnkeyatts=i.indnatts
   AND NOT i.indisunique AND NOT i.indisexclusion AND i.indexprs IS NULL
   AND 0=ALL(i.indoption) AND c.reloptions IS NULL
   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_opclass WHERE oid=ANY(i.indclass) AND NOT opcdefault)
   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=i.indexrelid)
   AND ARRAY(SELECT pg_get_indexdef(i.indexrelid,n,true)
             FROM generate_series(1,i.indnatts) AS n ORDER BY n)=string_to_array($3,',')
   AND pg_get_expr(i.indpred,i.indrelid) IS NOT DISTINCT FROM NULLIF($4,'')
 FROM pg_catalog.pg_index i
 JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
 JOIN pg_catalog.pg_am am ON am.oid=c.relam
 WHERE i.indexrelid=to_regclass($1)`
	var matches bool
	err = pool.QueryRowContext(ctx, check, "public."+s.name, "public."+s.table, s.keys, s.predicate).
		Scan(&valid, &matches)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if !matches {
		return true, false, fmt.Errorf("%s 同名索引与预期定义不符，请核对后重试", s.name)
	}
	return true, valid, nil
}

// 并发建索引中断后，IF NOT EXISTS 会跳过同名无效索引。核对归属后才能重建。
func (s indexSpec) ensure(ctx context.Context, pool *sql.DB, create, drop string) error {
	exists, valid, err := s.state(ctx, pool)
	if err != nil || valid {
		return err
	}
	if exists {
		if _, err := pool.ExecContext(ctx, drop); err != nil {
			return err
		}
	}
	if _, err := pool.ExecContext(ctx, create); err != nil {
		return err
	}
	_, valid, err = s.state(ctx, pool)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("%s 重建后的索引无效", s.name)
	}
	return nil
}

func ensureRoleSource(ctx context.Context, pool *sql.DB) error {
	create, drop, found := strings.Cut(roleSourceIndex, "-- +goose Down")
	if !found {
		return errors.New("找不到角色来源索引的回退语句")
	}
	s := indexSpec{
		name: "idx_role_binding_source", table: "role_binding",
		keys: "tenant_id,source_provider_id", predicate: "(source_provider_id IS NOT NULL)",
	}
	return s.ensure(ctx, pool, create, drop)
}

func auditIndex(table string) indexSpec {
	return indexSpec{name: "idx_" + table + "_tenant_id_received_at_id", table: table, keys: "tenant_id,received_at,id"}
}

func indexAuditLogs(ctx context.Context, pool *sql.DB, app string) error {
	parent := auditIndex("audit_log")
	exists, _, err := parent.state(ctx, pool)
	if err != nil {
		return err
	}
	if !exists {
		return errors.New("审计父索引不存在")
	}
	const remaining = `SELECT p.relname,
    has_table_privilege($1, p.oid, 'UPDATE,DELETE,TRUNCATE')
 FROM pg_catalog.pg_inherits AS h
 JOIN pg_catalog.pg_class AS p ON p.oid = h.inhrelid
 WHERE h.inhparent = 'public.audit_log'::regclass
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_index AS i
       JOIN pg_catalog.pg_inherits AS a ON a.inhrelid = i.indexrelid
       WHERE i.indrelid = p.oid AND i.indisvalid
         AND a.inhparent = 'public.idx_audit_log_tenant_id_received_at_id'::regclass)
   AND p.relnamespace = 'public'::regnamespace ORDER BY p.relname LIMIT 1`
	for {
		var table string
		var writable bool
		err := pool.QueryRowContext(ctx, remaining, app).Scan(&table, &writable)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		month, err := time.Parse("200601", strings.TrimPrefix(table, "audit_log_p"))
		if err != nil || db.PartitionName("audit_log", month) != table || writable {
			return fmt.Errorf("审计分区 %q 名称或只追加授权不符合预期", table)
		}
		if err := indexPartition(ctx, pool, table); err != nil {
			return fmt.Errorf("%s: %w", table, err)
		}
	}
	_, valid, err := parent.state(ctx, pool)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("审计父索引未完整挂载，请核对分区后重试")
	}
	return nil
}

func indexPartition(ctx context.Context, pool *sql.DB, table string) error {
	render := func(stmt string) string { return strings.ReplaceAll(stmt, "audit_log_part", table) }
	if err := auditIndex(table).ensure(ctx, pool, render(createAuditIndex), render(dropInvalidIndex)); err != nil {
		return err
	}
	_, err := pool.ExecContext(ctx, render(attachAuditIndex))
	return err
}
