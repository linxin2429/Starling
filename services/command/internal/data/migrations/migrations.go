// Package migrations 管理 command 的租户表、事务发件箱与平台角色授权。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 包含已登记的 SQL 迁移。
//
//go:embed *.sql
var FS embed.FS

// Roles 指定部署时实际使用的两个业务角色。
type Roles struct {
	App, Platform string
}

// GoMigrations 将基础设施表和依赖部署角色的授权同业务 SQL 一起交给 goose。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == r.Platform {
		return nil, errors.New("command: 平台账号和应用账号必须不同")
	}
	for _, role := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("command: 部署角色: %w", err)
		}
	}
	// 即使平台角色具有 BYPASSRLS，也只能对表执行登记的操作。清理请求仅需按时间选择主键。
	up := []string{
		"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM " + r.Platform,
		"GRANT SELECT ON command, broadcast TO " + r.Platform,
		"GRANT SELECT, UPDATE, DELETE ON command_timer_intent TO " + r.Platform,
		"GRANT SELECT (id, created_at), DELETE ON command_request TO " + r.Platform,
		"REVOKE DELETE, TRUNCATE ON command, broadcast, script_circuit_override FROM " + r.App,
	}
	down := []string{
		"REVOKE ALL ON command, broadcast, command_timer_intent, command_request FROM " + r.Platform,
		"GRANT DELETE ON command, broadcast, script_circuit_override TO " + r.App,
	}
	for _, name := range []string{"command", "broadcast", "command_timer_intent", "command_request"} {
		policy := "rls_" + name + "_platform ON " + name
		up = append(up, "CREATE POLICY "+policy+" TO "+r.Platform+" USING (current_setting('"+
			db.SettingBypassRLS+"', true) = 'on')")
		down = append(down, "DROP POLICY IF EXISTS "+policy)
	}
	ruleUp := []string{
		"REVOKE ALL ON command_rule_action FROM " + r.Platform,
		"GRANT SELECT (tenant_id, command_id, created_at, review_at, finished_at, write_state) " +
			"ON command_rule_action TO " + r.Platform,
		"CREATE POLICY rls_command_rule_action_platform ON command_rule_action TO " + r.Platform +
			" USING (current_setting('" + db.SettingBypassRLS + "', true) = 'on')",
		"REVOKE TRUNCATE, UPDATE ON command_rule_action FROM " + r.App,
		"GRANT UPDATE (write_state, write_generation, payload_digest, first_attempt_at, review_at, review_trigger, " +
			"finished_at, updated_at, updated_by) ON command_rule_action TO " + r.App,
	}
	ruleDown := []string{
		"DROP POLICY IF EXISTS rls_command_rule_action_platform ON command_rule_action",
		"GRANT UPDATE ON command_rule_action TO " + r.App,
		"REVOKE ALL ON command_rule_action FROM " + r.Platform,
	}
	cursorUp := []string{
		"REVOKE ALL ON command_resend_cursor FROM " + r.Platform,
		"GRANT SELECT (tenant_id, id, next_at) ON command_resend_cursor TO " + r.Platform,
		"CREATE POLICY rls_command_resend_cursor_platform ON command_resend_cursor TO " + r.Platform +
			" USING (current_setting('" + db.SettingBypassRLS + "', true) = 'on')",
		"REVOKE TRUNCATE, UPDATE ON command_resend_cursor FROM " + r.App,
		"GRANT UPDATE (session_epoch, start_id, owner, next_at, updated_at, updated_by) " +
			"ON command_resend_cursor TO " + r.App,
	}
	cursorDown := []string{
		"DROP POLICY IF EXISTS rls_command_resend_cursor_platform ON command_resend_cursor",
		"GRANT UPDATE ON command_resend_cursor TO " + r.App,
		"REVOKE ALL ON command_resend_cursor FROM " + r.Platform,
	}
	return []*goose.Migration{
		goose.NewGoMigration(20261224160000, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		goose.NewGoMigration(20261224160600, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n"))),
		goose.NewGoMigration(20261227132800, exec(strings.Join(ruleUp, ";\n")), exec(strings.Join(ruleDown, ";\n"))),
		goose.NewGoMigration(20261227145800,
			exec(strings.Join(cursorUp, ";\n")), exec(strings.Join(cursorDown, ";\n"))),
		jobGrants(r),
	}, nil
}

func jobGrants(r Roles) *goose.Migration {
	const tables = "job, job_execution, job_progress, job_target_upload"
	revoke := "REVOKE ALL ON " + tables + " FROM " + r.Platform
	up := make([]string, 0, 7)
	up = append(up, revoke,
		"REVOKE TRUNCATE ON "+tables+" FROM "+r.App,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON "+tables+" TO "+r.App,
		"GRANT SELECT (id, tenant_id, state, next_run_at, finished_at, created_at, selection) ON job TO "+r.Platform,
		"GRANT SELECT (id, tenant_id, expire_at) ON job_target_upload TO "+r.Platform,
	)
	down := make([]string, 0, 3)
	down = append(down, revoke)
	for _, table := range []string{"job", "job_target_upload"} {
		policy := "rls_" + table + "_platform ON " + table
		up = append(up, "CREATE POLICY "+policy+" FOR SELECT TO "+r.Platform+
			" USING (current_setting('"+db.SettingBypassRLS+"', true) = 'on')")
		down = append(down, "DROP POLICY IF EXISTS "+policy)
	}
	return goose.NewGoMigration(20261231164800, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n")))
}

// PartitionSpecs 在迁移作业中仅预建执行分区。运行时由平台账号核对跨租户依赖后才能卸载。
func PartitionSpecs(r Roles, retention, jobRetention time.Duration, platform *db.DB) []db.PartitionSpec {
	specs := make([]db.PartitionSpec, 0, 3)
	for _, table := range []string{"command", "broadcast"} {
		specs = append(specs, db.PartitionSpec{
			Table: table, Retention: retention, RLS: &db.RLSOptions{},
			Grants: []db.PartitionGrant{{Role: r.App, Revoke: true, Privileges: []string{"DELETE", "TRUNCATE"}}},
		})
	}
	jobs := db.PartitionSpec{
		Table: "job_execution", RLS: &db.RLSOptions{},
		Grants: []db.PartitionGrant{
			{Role: r.App, Privileges: []string{"SELECT", "INSERT", "UPDATE", "DELETE"}},
			{Role: r.App, Revoke: true, Privileges: []string{"TRUNCATE"}},
			{Role: r.Platform, Revoke: true, Privileges: []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"}},
		},
	}
	if platform != nil {
		jobs.Retention = jobRetention
		jobs.BeforeDetach = func(ctx context.Context, start, end time.Time) (bool, error) {
			return jobMonthEmpty(ctx, platform, r.Platform, start, end)
		}
	}
	return append(specs, jobs)
}

// 仅 AllowPlatform 不能证明连接有跨租户可见性。错误的角色和滞后的备库都可能看到空集。
func jobMonthEmpty(ctx context.Context, pool *db.DB, role string, start, end time.Time) (bool, error) {
	// 创建时间受 ck_job_created_at 约束，可沿主键定位月份，无需逐租户扫描。
	const query = `SELECT current_user = ? AND NOT pg_is_in_recovery() AND (
 NOT row_security_active('public.job') OR EXISTS (
  SELECT 1 FROM pg_catalog.pg_policy WHERE polrelid='public.job'::regclass
   AND polname='rls_job_platform' AND current_user::regrole::oid=ANY(polroles))),
 NOT EXISTS (SELECT 1 FROM public.job WHERE id >= ? AND id < ?)`
	var empty bool
	err := pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var allowed bool
		row := pool.Conn(ctx).Raw(query, role, monthBound(start), monthBound(end)).Row()
		if err := row.Scan(&allowed, &empty); err != nil {
			return db.MapError(err)
		}
		if !allowed {
			return errors.New("command: 卸载执行分区前须使用主库平台角色核对当月任务")
		}
		return nil
	}, db.ReadOnly())
	return err == nil && empty, err
}

// 取 UUIDv7 前 48 位毫秒，低位全部置零以包含月初同一毫秒生成的每个任务。
func monthBound(t time.Time) uuid.UUID {
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:8], uint64(t.UnixMilli())<<16)
	return id
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("command: 迁移: %w", err)
		}
		return nil
	}}
}
