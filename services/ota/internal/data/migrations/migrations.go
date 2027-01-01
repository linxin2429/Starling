// Package migrations 管理 OTA 业务表、发件箱、核对任务和平台任务的列级权限。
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
)

// FS 包含 OTA 的 SQL 迁移。
//
//go:embed *.sql
var FS embed.FS

// Roles 指定实际部署的应用账号和平台任务账号。
type Roles struct {
	App, Platform string
}

// GoMigrations 为按业务状态去重的 OTA 服务只创建发件箱。核对任务使用共享长任务结构。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == r.Platform {
		return nil, errors.New("ota: 应用账号与平台任务账号必须不同")
	}
	for _, name := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(name); err != nil {
			return nil, fmt.Errorf("ota: 迁移角色: %w", err)
		}
	}
	task, err := lro.Migration(20261231164701, "ota_task", lro.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("ota: 核对任务迁移: %w", err)
	}
	return []*goose.Migration{
		goose.NewGoMigration(20261231164700, exec(outbox.OutboxSchemaUp), exec("DROP TABLE IF EXISTS mq_outbox")),
		task,
		grants(r),
	}, nil
}

func grants(r Roles) *goose.Migration {
	// 仅允许平台任务扫描候选，具体处理回到应用账号的单租户事务。ota_task 已由 lro 创建平台策略。
	tables := []struct{ table, columns string }{
		{"ota_package", "tenant_id,id,object_sweep_at,deleted_at"},
		{"ota_job", "tenant_id,id,release_pending,ended_at,state"},
		{"ota_device_module", "tenant_id,id,report_due_at,job_id"},
		{"ota_tenant_usage", "tenant_id,firmware_storage_bytes"},
	}
	up := make([]string, 0, 6+2*len(tables))
	down := make([]string, 0, 3+2*len(tables))
	up = append(up,
		"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM "+r.Platform,
		"GRANT SELECT (tenant_id,id,state,end_time,progress_time) ON ota_task TO "+r.Platform,
		"REVOKE TRUNCATE ON ota_package, ota_job, ota_device_module, ota_tenant_usage, ota_task FROM "+r.App,
		"REVOKE DELETE ON ota_device_module FROM "+r.App,
		"REVOKE UPDATE ON ota_package FROM "+r.App,
		"GRANT UPDATE (display_name,description,md5,platform_sign,state,check_error,check_task_id,verify_job_id,"+
			"verified_at,object_sweep_at,revision,deleted_at,updated_at,updated_by) ON ota_package TO "+r.App,
	)
	down = append(down,
		"GRANT SELECT ON ota_task TO "+r.Platform,
		"GRANT DELETE ON ota_device_module TO "+r.App,
		"GRANT UPDATE ON ota_package TO "+r.App,
	)
	for _, item := range tables {
		policy := "rls_" + item.table + "_platform ON " + item.table
		up = append(up,
			"CREATE POLICY "+policy+" FOR SELECT TO "+r.Platform+
				" USING (current_setting('"+db.SettingBypassRLS+"', true) = 'on')",
			"GRANT SELECT ("+item.columns+") ON "+item.table+" TO "+r.Platform)
		down = append(down, "DROP POLICY IF EXISTS "+policy, "REVOKE ALL ON "+item.table+" FROM "+r.Platform)
	}
	return goose.NewGoMigration(20261231164706, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n")))
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("ota: 执行迁移: %w", err)
		}
		return nil
	}}
}
