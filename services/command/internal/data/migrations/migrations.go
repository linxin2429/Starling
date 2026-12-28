// Package migrations 管理 command 的租户表、事务发件箱与平台角色授权。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"strings"
	"time"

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
	}, nil
}

// PartitionSpecs 预建两张月分区表的分区，直接访问分区也强制租户隔离。
func PartitionSpecs(appRole string, retention time.Duration) []db.PartitionSpec {
	specs := make([]db.PartitionSpec, 0, 2)
	for _, table := range []string{"command", "broadcast"} {
		specs = append(specs, db.PartitionSpec{
			Table: table, Retention: retention, RLS: &db.RLSOptions{},
			Grants: []db.PartitionGrant{{Role: appRole, Revoke: true, Privileges: []string{"DELETE", "TRUNCATE"}}},
		})
	}
	return specs
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("command: 迁移: %w", err)
		}
		return nil
	}}
}
