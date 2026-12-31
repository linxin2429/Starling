// Package migrations 声明 data 的 SQL 迁移与共享的消息、任务表迁移。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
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
	return []*goose.Migration{
		goose.NewGoMigration(20261224160000, exec(outbox.SchemaUp), exec(outbox.SchemaDown)), task,
		ingestPermissions(r), aggregatePermissions(r), rollupPermissions(r), replayPermissions(r),
		archivePermissions(r), checkpointPermissions(r), writerPermissions(r), budgetPermissions(r),
		recoveryPermissions(r), statusGapPermissions(r), readerPermissions(r),
		telemetryTables(), telemetryPermissions(r),
	}, nil
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("data: 执行迁移: %w", err)
		}
		return nil
	}}
}
