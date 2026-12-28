package migrations

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 只允许迁移账号改变归档证明。API 仅可读，独立 writer 与平台扫描池均无法变更。
func archivePermissions(r Roles) *goose.Migration {
	const permissions = `REVOKE ALL ON data_archive_guard FROM PUBLIC,%s,%s,%s;
 GRANT SELECT ON data_archive_guard TO %s;`
	up := &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(permissions, r.App, r.Platform, r.Writer, r.App)); err != nil {
			return err
		}
		const bind = "SELECT set_config('app.tenant_id',$1,true)"
		if _, err := tx.ExecContext(ctx, bind, audit.PlatformTenantID); err != nil {
			return err
		}
		const insert = `INSERT INTO data_archive_guard(id,tenant_id,archive_db)
 VALUES ($1,$2,'iot_ops')`
		_, err := tx.ExecContext(ctx, insert, idgen.New(), audit.PlatformTenantID)
		return err
	}}
	down := exec(fmt.Sprintf("REVOKE SELECT ON data_archive_guard FROM %s", r.App))
	return goose.NewGoMigration(20261227130002, up, down)
}
