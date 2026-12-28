// Package migrations 是 iam 的数据库迁移（goose，PG-48）：SQL 迁移文件嵌入二进制，
// 依赖部署角色名的语句（平台策略、GRANT / REVOKE）与基础设施表以 Go 迁移注册（设计文档第 8.2 节「角色名参数化」）。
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
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 是嵌入的 SQL 迁移文件。
//
//go:embed *.sql
var FS embed.FS

// Go 迁移版本按功能接续对应的 SQL 迁移。
const (
	versionOutbox             = 20261111010000
	versionGrants             = 20261111019000
	versionSecurityPrivileges = 20261227052301
)

// Roles 是迁移中引用的部署角色名（PG-03）。
type Roles struct {
	// App 为运行时账号（默认 iam_app）。
	App string
	// Platform 为平台任务账号（默认 iam_platform）。
	Platform string
}

// GoMigrations 返回 iam 的 Go 迁移：
//
//   - 20261111010000：mq_outbox / mq_inbox（pkg/mq 维护的基础设施表，PG-21）；
//   - 20261111019000：tenant_data_key 的平台策略（只对平台账号、且只在 app.bypass_rls = on 时放行，
//     iam_platform 为 BYPASSRLS 或 NOBYPASSRLS 时都正确，设计文档第 8.3 节）；平台账号只获得 DEK 重新包装所需的权限；
//     审计表与登录日志撤销应用账号的 UPDATE、DELETE、TRUNCATE（只追加，SEC-120）；租户表撤销应用账号的 DELETE、TRUNCATE（租户行永不物理删除）。
//   - 20261227052301：撤销安全样本默认授权，按分钟采样、核对和保留期清理的实际用途授予应用角色。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.Platform == r.App {
		return nil, errors.New("migrations: 平台和应用角色必须独立")
	}
	for _, role := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("migrations: 角色名: %w", err)
		}
	}
	grants := strings.Join([]string{
		fmt.Sprintf("CREATE POLICY rls_tenant_data_key_platform ON tenant_data_key TO %s\n"+
			"    USING (current_setting('%s', true) = 'on')\n"+
			"    WITH CHECK (current_setting('%s', true) = 'on')",
			r.Platform, db.SettingBypassRLS, db.SettingBypassRLS),
		"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM " + r.Platform,
		"GRANT SELECT, UPDATE, DELETE ON tenant_data_key TO " + r.Platform,
		"GRANT SELECT ON tenant TO " + r.Platform,
		"REVOKE UPDATE, DELETE, TRUNCATE ON audit_log, login_log FROM " + r.App,
		"REVOKE DELETE, TRUNCATE ON tenant FROM " + r.App,
	}, ";\n") + ";"
	revert := strings.Join([]string{
		"DROP POLICY IF EXISTS rls_tenant_data_key_platform ON tenant_data_key",
		"GRANT UPDATE, DELETE ON audit_log, login_log TO " + r.App,
		"GRANT DELETE ON tenant TO " + r.App,
	}, ";\n") + ";"
	return []*goose.Migration{
		goose.NewGoMigration(versionOutbox, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		goose.NewGoMigration(versionGrants, exec(grants), exec(revert)),
		securityPrivileges(r),
	}, nil
}

// 安全采样通过应用池枚举平台级 tenant 表，再在各自租户事务内统计。
// 清理使用 FOR UPDATE SKIP LOCKED，需要至少一个 UPDATE 列。额外的限制策略只允许锁定，
// 即使是 updated_at 也不能真正改写。实际到期清理由同一租户事务的 DELETE 完成。
func securityPrivileges(r Roles) *goose.Migration {
	const up = `REVOKE ALL ON security_sample FROM PUBLIC, %[1]s, %[2]s;
 GRANT SELECT (id,tenant_id,kind,scope,subject_id,window_end,created_at,event_id,value),
 INSERT (id,tenant_id,kind,scope,subject_id,window_start,window_end,value,complete,resolved,
         event_id,created_at,updated_at,created_by,updated_by),
 UPDATE (updated_at), DELETE ON security_sample TO %[1]s;
 CREATE POLICY rls_security_sample_lock ON security_sample AS RESTRICTIVE FOR UPDATE TO %[1]s
 USING (tenant_id = current_setting('app.tenant_id')::uuid) WITH CHECK (false);`
	const down = `DROP POLICY rls_security_sample_lock ON security_sample;
 REVOKE ALL ON security_sample FROM %[1]s;
 GRANT SELECT, INSERT, UPDATE, DELETE ON security_sample TO %[1]s;`
	return goose.NewGoMigration(versionSecurityPrivileges, exec(fmt.Sprintf(up, r.App, r.Platform)),
		exec(fmt.Sprintf(down, r.App)))
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("migrations: %w", err)
		}
		return nil
	}}
}
