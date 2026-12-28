// Package migrations 注册规则服务的业务表、任务、密钥表和逐角色权限。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"strings"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 包含所有版本的 SQL 迁移。
//
//go:embed *.sql
var FS embed.FS

// TaskTable 由发布和受控重算共用。
const TaskTable = "rule_task"

// Roles 将部署时确定的角色名带入授权迁移。Sink 为空只适用于未启用出站的独立部署。
type Roles struct{ App, Platform, Sink string }

// GoMigrations 登记所有依赖部署参数的模式变更。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == r.Platform || r.Sink == r.Platform || r.Sink == r.App {
		return nil, errors.New("rule: 迁移角色必须独立")
	}
	roles := []string{r.App, r.Platform}
	if r.Sink != "" {
		roles = append(roles, r.Sink)
	}
	for _, role := range roles {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("rule: 非法部署角色: %w", err)
		}
	}
	task, err := lro.Migration(20261227050020, TaskTable, lro.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("rule: 任务表: %w", err)
	}
	dek, err := dekstore.Migration(20261227050030, dekstore.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("rule: 密钥表: %w", err)
	}
	migrations := []*goose.Migration{
		goose.NewGoMigration(20261227050000, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		goose.NewGoMigration(20261227050010, exec(outbox.RuleArchiveSchemaUp), exec(outbox.RuleArchiveSchemaDown)),
		task, dek, grants(r),
	}
	if r.Sink != "" {
		migrations = append(migrations, sinkGrants(r))
	}
	return migrations, nil
}

func grants(r Roles) *goose.Migration {
	up := make([]string, 0, 8)
	up = append(up,
		"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM "+r.Platform,
		"GRANT SELECT (tenant_id) ON rule_catalog TO "+r.Platform,
		// 平台清理器只枚举任务定位键和到期列。当前未登记 DEK 重包装任务，不授予密钥访问权。
		"GRANT SELECT (tenant_id,id,state,end_time,progress_time) ON "+TaskTable+" TO "+r.Platform,
		"CREATE POLICY rls_rule_catalog_platform ON rule_catalog FOR SELECT TO "+r.Platform+
			" USING (current_setting('"+db.SettingBypassRLS+"',true) = 'on')",
		"REVOKE DELETE, TRUNCATE ON rule_definition, rule_binding FROM "+r.App,
	)
	down := make([]string, 0, 6)
	down = append(down,
		"DROP POLICY IF EXISTS rls_rule_catalog_platform ON rule_catalog",
		"REVOKE ALL ON rule_catalog FROM "+r.Platform,
		"GRANT SELECT ON "+TaskTable+", tenant_data_key TO "+r.Platform,
		"GRANT DELETE ON rule_definition, rule_binding TO "+r.App,
	)
	for _, table := range []string{
		"rule_sub_gap", "rule_delivery_attempt", "rule_delivery",
		"rule_execution_log", "rule_execution", "rule_action", "rule_archive_pending",
	} {
		policy := "rls_" + table + "_retention ON " + table
		up = append(up, "CREATE POLICY "+policy+" FOR SELECT TO CURRENT_USER"+
			" USING (current_setting('app.rule_retention',true) = 'on')")
		down = append(down, "DROP POLICY IF EXISTS "+policy)
	}
	return goose.NewGoMigration(20261227050800, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n")))
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("rule: 执行迁移: %w", err)
		}
		return nil
	}}
}
