// Package migrations 是 iam 的数据库迁移（goose，PG-48）：SQL 迁移文件嵌入二进制，
// 依赖部署角色名的语句（平台策略、GRANT / REVOKE）与基础设施表以 Go 迁移注册（设计文档第 8.2 节「角色名参数化」）。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"strings"

	"github.com/pressly/goose/v3"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/mq/outbox"
)

// FS 是嵌入的 SQL 迁移文件。
//
//go:embed *.sql
var FS embed.FS

// Go 迁移的版本号（T1 版本段 20261111010000～20261111019999）。
const (
	versionOutbox = 20261111010000
	versionGrants = 20261111019000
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
func GoMigrations(r Roles) ([]*goose.Migration, error) {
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
	}, nil
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("migrations: %w", err)
		}
		return nil
	}}
}
