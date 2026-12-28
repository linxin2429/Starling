// Package migrations 管理告警库的租户隔离、月分区和平台角色最小授权。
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

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 是受 goose 管理的全部业务迁移。
//
//go:embed *.sql
var FS embed.FS

// TaskTable 是归属于 alarm 服务的导出任务表。
const TaskTable = "alarm_task"

const schemaVersion int64 = 20261227131800

// Roles 指定部署时的业务角色。
type Roles struct{ App, Platform string }

// GoMigrations 先建共享设施及业务表，再应用最小权限。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == r.Platform {
		return nil, errors.New("alarm: 平台账号和应用账号必须不同")
	}
	for _, role := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("alarm: 迁移角色: %w", err)
		}
	}
	task, err := lro.Migration(20261227131600, TaskTable, lro.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("alarm: 任务迁移: %w", err)
	}
	dek, err := dekstore.Migration(20261227131700, dekstore.Roles{Platform: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("alarm: 密钥迁移: %w", err)
	}
	return []*goose.Migration{
		goose.NewGoMigration(20261227130900, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		grants(r), task, dek, sharedGrants(r),
	}, nil
}

// 共享迁移默认向平台授予整表 SELECT。告警平台只负责枚举过期和停滞任务，未登记跨租户密钥任务。
func sharedGrants(r Roles) *goose.Migration {
	up := []string{
		"REVOKE ALL ON alarm_task, tenant_data_key FROM " + r.Platform,
		"REVOKE TRUNCATE ON alarm_task, tenant_data_key FROM " + r.App,
		"REVOKE SELECT (id, updated_at) ON alarm_work FROM " + r.Platform,
		"REVOKE SELECT (expires_at) ON alarm_request FROM " + r.Platform,
		"REVOKE SELECT (tenant_id, run_day) ON alarm_inspection FROM " + r.Platform,
		"REVOKE SELECT (tenant_id, record_created_at) ON alarm_export_row FROM " + r.Platform,
		"REVOKE SELECT (tenant_id, created_at) ON alarm_instance_change FROM " + r.Platform,
		"REVOKE SELECT (tenant_id, updated_at, outcome) ON alarm_signal FROM " + r.Platform,
		"GRANT SELECT (tenant_id, id, state, end_time, progress_time) ON alarm_task TO " + r.Platform,
	}
	// 仅限本地回退，清除本次新增的列级权限。不在回退中重新开放密文或任务正文。
	down := "REVOKE SELECT (tenant_id, id, state, end_time, progress_time) ON alarm_task FROM " + r.Platform
	return goose.NewGoMigration(schemaVersion, exec(strings.Join(up, ";\n")), exec(down))
}

func grants(r Roles) *goose.Migration {
	up := make([]string, 0, 25)
	up = append(up,
		"CREATE POLICY rls_alarm_export_row_partition ON alarm_export_row FOR SELECT TO CURRENT_USER "+
			"USING (current_setting('app.partition_check',true)='on')",
		"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM "+r.Platform,
		"REVOKE TRUNCATE ON ALL TABLES IN SCHEMA public FROM "+r.App,
		"REVOKE INSERT, UPDATE, DELETE ON goose_db_version FROM "+r.App,
		"REVOKE UPDATE, DELETE ON alarm_record FROM "+r.App,
		"REVOKE DELETE ON alarm_template, alarm_policy, alarm_on_call_group, alarm_silence FROM "+r.App,
	)
	down := make([]string, 0, 23)
	down = append(down, "DROP POLICY IF EXISTS rls_alarm_export_row_partition ON alarm_export_row",
		"GRANT UPDATE, DELETE ON alarm_record TO "+r.App,
		"GRANT INSERT, UPDATE, DELETE ON goose_db_version TO "+r.App,
		"GRANT DELETE ON alarm_template, alarm_policy, alarm_on_call_group, alarm_silence TO "+r.App,
	)
	// 平台只列举候选租户，不访问业务快照和密文。全部实际写入仍使用应用角色。
	for _, s := range []struct{ name, cols string }{
		{"alarm_work", "tenant_id, id, kind, due_at, lease_until, created_at, updated_at"},
		{"alarm_usage", "tenant_id"},
		{"alarm_template", "tenant_id"},
		{"alarm_on_call_group", "tenant_id"},
		{"alarm_request", "tenant_id, expires_at"},
		{"alarm_inspection", "tenant_id, run_day"},
		{"alarm_export_row", "tenant_id, record_created_at"},
		{"alarm_instance_change", "tenant_id, created_at"},
		{"alarm_signal", "tenant_id, updated_at, outcome"},
	} {
		up = append(up, "GRANT SELECT ("+s.cols+") ON "+s.name+" TO "+r.Platform,
			"CREATE POLICY rls_"+s.name+"_platform ON "+s.name+" TO "+r.Platform+
				" USING (current_setting('"+db.SettingBypassRLS+"', true) = 'on')")
		down = append(down, "DROP POLICY IF EXISTS rls_"+s.name+"_platform ON "+s.name,
			"REVOKE ALL ON "+s.name+" FROM "+r.Platform)
	}
	return goose.NewGoMigration(20261227131500, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n")))
}

// PartitionSpecs 每日维护当前月和未来三个月。仍被导出明细引用的分区阻止自动分离。
func PartitionSpecs(r Roles, retention time.Duration, pool *db.DB) []db.PartitionSpec {
	return []db.PartitionSpec{{
		Table: "alarm_record", Retention: retention, PremakeMonths: 3, RLS: &db.RLSOptions{},
		Grants: []db.PartitionGrant{
			{Role: r.App, Revoke: true, Privileges: []string{"UPDATE", "DELETE", "TRUNCATE"}},
			{Role: r.Platform, Revoke: true, Privileges: []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"}},
		},
		BeforeDetach: func(ctx context.Context, start, end time.Time) (bool, error) {
			var ok bool
			// 维护只使用迁移身份。该 SELECT 策略限于表所有者和当前事务，不授予业务角色。
			err := pool.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
				if err := pool.Conn(ctx).Exec("SELECT set_config('app.partition_check','on',true)").Error; err != nil {
					return err
				}
				return pool.Conn(ctx).Raw(`SELECT NOT EXISTS (SELECT 1 FROM alarm_export_row
					WHERE record_created_at >= ? AND record_created_at < ?)`, start, end).Row().Scan(&ok)
			}, db.ReadOnly())
			if err != nil {
				return false, fmt.Errorf("alarm: 分区引用复核: %w", err)
			}
			return ok, nil
		},
	}}
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("alarm: 迁移失败: %w", err)
		}
		return nil
	}}
}
