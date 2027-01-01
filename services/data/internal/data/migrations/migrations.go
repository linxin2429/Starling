// Package migrations 声明 data 的 SQL 迁移与共享的消息、任务表迁移。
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
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
)

// FS 是编译进服务二进制的 SQL 迁移文件。
//
//go:embed *.sql
var FS embed.FS

// TaskTable 是包含批量重放任务的长任务表。
const TaskTable = "data_task"

// Roles 是 API、写入及平台只读账号。
type Roles struct {
	App      string
	Platform string
	Writer   string
}

// GoMigrations 按序登记消息表和长任务表，平台账号只允许列出待清理任务。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if err := errors.Join(db.ValidateIdentifier(r.App), db.ValidateIdentifier(r.Platform),
		db.ValidateIdentifier(r.Writer)); err != nil {
		return nil, fmt.Errorf("data: 角色名: %w", err)
	}
	if r.App == r.Platform || r.App == r.Writer || r.Writer == r.Platform {
		return nil, errors.New("data: API、写入与平台角色必须不同")
	}
	task, err := lro.Migration(20261224160200, TaskTable, lro.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("data: 创建任务迁移: %w", err)
	}
	role, err := purge.Role(r.App)
	if err != nil {
		return nil, err
	}
	return []*goose.Migration{
		goose.NewGoMigration(20261224160000, exec(outbox.SchemaUp), exec(outbox.SchemaDown)), task,
		ingestPermissions(r), aggregatePermissions(r), rollupPermissions(r), replayPermissions(r),
		archivePermissions(r), checkpointPermissions(r), writerPermissions(r), budgetPermissions(r),
		recoveryPermissions(r), statusGapPermissions(r), readerPermissions(r),
		telemetryTables(), telemetryPermissions(r),
		purgePolicies(role),
	}, nil
}

// 平台表原有账号仍可跨租户读写。只删账号只看得到本租户的产品和存储记录。
func purgePolicies(role string) *goose.Migration {
	var up, down strings.Builder
	for _, table := range []string{"super_table", "schema_request", "tenant_storage"} {
		column := "product_tenant_id"
		if table == "tenant_storage" {
			column = "id"
		}
		fmt.Fprintf(&up, `ALTER TABLE %[1]s ENABLE ROW LEVEL SECURITY;
ALTER TABLE %[1]s FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_%[1]s_all ON %[1]s USING (true);
CREATE POLICY rls_%[1]s_purge ON %[1]s AS RESTRICTIVE TO %[2]s
 USING (%[3]s = current_setting('app.tenant_id')::uuid);
`, table, role, column)
		fmt.Fprintf(&down, `REVOKE ALL ON %[1]s FROM %[2]s;
DROP POLICY rls_%[1]s_purge ON %[1]s;
DROP POLICY rls_%[1]s_all ON %[1]s;
ALTER TABLE %[1]s NO FORCE ROW LEVEL SECURITY;
ALTER TABLE %[1]s DISABLE ROW LEVEL SECURITY;
`, table, role)
	}
	return goose.NewGoMigration(20270101060000, exec(up.String()), exec(down.String()))
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("data: 执行迁移: %w", err)
		}
		return nil
	}}
}
