// Package migrations 是 product 的数据库迁移（goose，PG-48）：SQL 迁移文件嵌入二进制，
// 基础设施表（mq_outbox / mq_inbox、tenant_data_key）与引用部署角色名的 GRANT / REVOKE 以 Go 迁移注册（设计文档第 8.2 节）。
//
// 版本段（设计第 19 节「并行约束」）：T1 20261206010000～20261206019999，T2 2026120602xxxx，T3 2026120603xxxx，
// T4 2026120604xxxx，T5 2026120605xxxx；已合入的迁移不再修改，补充内容按版本段新增文件。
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
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 是嵌入的 SQL 迁移文件。
//
//go:embed *.sql
var FS embed.FS

// Go 迁移的版本号。
const (
	versionOutbox       = 20261206010000
	versionDEK          = 20261206010700
	versionGrants       = 20261206019000
	versionScriptGrants = 20261224155939
)

// Roles 是迁移中引用的部署角色名（PG-03）。
type Roles struct {
	// App 为运行时账号（默认 product_app）。
	App string
	// Platform 为平台任务账号（默认 product_platform）。
	Platform string
}

// GoMigrations 返回 product 的 Go 迁移：
//
//   - 20261206010000：mq_outbox / mq_inbox（pkg/mq 维护的基础设施表，PG-21）；
//   - 20261206010700：tenant_data_key（pkg/dekstore：租户策略、只对平台账号且 app.bypass_rls = on 时放行的平台策略、
//     平台账号只有 SELECT）；
//   - 20261206019000：路由表 product_key_route 的列级权限（应用账号只有 SELECT、INSERT 与
//     UPDATE (deleted_at, updated_at, updated_by)，不能删除、不能修改 product_key 与 owner_tenant_id，第 8.3 节）；
//     物模型版本只插入（撤销应用账号的 UPDATE、DELETE、TRUNCATE，版本不可变）；品类只软删除
//     （撤销应用账号的 DELETE、TRUNCATE，编码含已删除行永不复用，第 8.2 节）。
//   - 20261224155939：已发布的脚本版本只允许应用账号查询与插入。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == "" || r.Platform == "" {
		return nil, errors.New("migrations: 需要应用账号与平台账号的角色名")
	}
	for _, role := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("migrations: 角色名: %w", err)
		}
	}
	dek, err := dekstore.Migration(versionDEK, dekstore.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	grants := strings.Join([]string{
		"REVOKE UPDATE, DELETE, TRUNCATE ON product_key_route FROM " + r.App,
		"GRANT SELECT, INSERT ON product_key_route TO " + r.App,
		"GRANT UPDATE (deleted_at, updated_at, updated_by) ON product_key_route TO " + r.App,
		"REVOKE UPDATE, DELETE, TRUNCATE ON product_tsl_version FROM " + r.App,
		"REVOKE DELETE, TRUNCATE ON product_category FROM " + r.App,
	}, ";\n") + ";"
	revert := strings.Join([]string{
		"REVOKE UPDATE (deleted_at, updated_at, updated_by) ON product_key_route FROM " + r.App,
		"GRANT UPDATE, DELETE ON product_key_route TO " + r.App,
		"GRANT UPDATE, DELETE ON product_tsl_version TO " + r.App,
		"GRANT DELETE ON product_category TO " + r.App,
	}, ";\n") + ";"
	return []*goose.Migration{
		goose.NewGoMigration(versionOutbox, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		dek,
		goose.NewGoMigration(versionGrants, exec(grants), exec(revert)),
		goose.NewGoMigration(versionScriptGrants,
			exec("REVOKE UPDATE, DELETE, TRUNCATE ON product_script_version FROM "+r.App),
			exec("GRANT UPDATE, DELETE ON product_script_version TO "+r.App)),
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
