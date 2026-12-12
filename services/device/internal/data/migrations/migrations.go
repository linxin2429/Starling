// Package migrations 是 device 的数据库迁移（goose，PG-48）：SQL 迁移文件嵌入二进制，基础设施表（mq_outbox / mq_inbox）、
// 任务表（pkg/lro）、DEK 表（pkg/dekstore）与引用部署角色名的 GRANT / REVOKE 以 Go 迁移注册（设计文档第 8.2 节）。
//
// 版本段（设计第 19 节「并行约束」）：T1 20261207010000～20261207019999，T2 2026120702xxxx，T3 2026120703xxxx，
// T4 2026120704xxxx，T5 2026120705xxxx，T6 2026120706xxxx；已合入的迁移不再修改，补充内容按版本段新增文件。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 是嵌入的 SQL 迁移文件。
//
//go:embed *.sql
var FS embed.FS

// TaskTable 是导入导出任务表（pkg/lro 的表结构，ADR-0036）。
const TaskTable = "device_task"

// Go 迁移的版本号（T1 版本段）。
const (
	versionOutbox = 20261207010000
	versionTask   = 20261207010600
	versionDEK    = 20261207010800
	versionGrants = 20261207019000
)

// Roles 是迁移中引用的部署角色名（PG-03）。
type Roles struct {
	// App 为运行时账号（默认 device_app）。
	App string
	// Platform 为平台任务账号（默认 device_platform）。
	Platform string
}

// GoMigrations 返回 device 的 Go 迁移：
//
//   - 20261207010000：mq_outbox / mq_inbox（pkg/mq 维护的基础设施表，含优先发布所需的部分索引，PG-21）；
//   - 20261207010600：device_task（pkg/lro：租户策略、只对平台账号且 app.bypass_rls = on 时放行的平台策略、平台账号只有
//     SELECT，供任务清理只读列出，第 8.3 节）；
//   - 20261207010800：tenant_data_key（pkg/dekstore：同上的平台只读策略，L-13）；
//   - 20261207019000：设备行与产品状态行只能软删除或写墓碑（撤销应用账号的 DELETE、TRUNCATE）：设备行由 P4 删除 saga
//     在各服务回执后清理（D-N-5），产品墓碑不可撤销（第 7.3 节）。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == "" || r.Platform == "" {
		return nil, errors.New("migrations: 需要应用账号与平台账号的角色名")
	}
	for _, role := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("migrations: 角色名: %w", err)
		}
	}
	task, err := lro.Migration(versionTask, TaskTable, lro.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	dek, err := dekstore.Migration(versionDEK, dekstore.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	grants := "REVOKE DELETE, TRUNCATE ON device FROM " + r.App + ";\n" +
		"REVOKE DELETE, TRUNCATE ON device_product_state FROM " + r.App + ";"
	revert := "GRANT DELETE ON device, device_product_state TO " + r.App + ";"
	return []*goose.Migration{
		goose.NewGoMigration(versionOutbox, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		task,
		dek,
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
