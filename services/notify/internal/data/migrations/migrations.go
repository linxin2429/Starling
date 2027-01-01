// Package migrations 提供通知业务迁移、最小权限平台扫描和月分区维护。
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
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
)

// FS 是经 goose 版本管理的通知表结构。
//
//go:embed *.sql
var FS embed.FS

// Roles 是部署时分配的应用账号和受限扫描账号。
type Roles struct {
	App, Platform string
}

// GoMigrations 先建立消息与密钥存储，最后撤销默认授权，仅向平台角色暴露调度候选列。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == r.Platform {
		return nil, errors.New("notify: 应用与平台角色必须区分")
	}
	for _, role := range []string{r.App, r.Platform} {
		if err := db.ValidateIdentifier(role); err != nil {
			return nil, fmt.Errorf("notify: 迁移角色: %w", err)
		}
	}
	dek, err := dekstore.Migration(20261227000001, dekstore.Roles{Platform: r.Platform})
	if err != nil {
		return nil, err
	}
	up := []string{
		"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM " + r.Platform,
		"REVOKE TRUNCATE ON ALL TABLES IN SCHEMA public FROM " + r.App,
		"REVOKE UPDATE, DELETE ON notify_receipt FROM " + r.App,
		"REVOKE DELETE ON notify_privacy FROM " + r.App,
		"REVOKE DELETE ON notification, notification_delivery, inbox_message, notify_attempt FROM " + r.App,
	}
	var down []string
	for _, table := range []string{"notify_due", "notify_dispatch_due"} {
		policy := "rls_" + table + "_platform ON " + table
		up = append(up, "CREATE POLICY "+policy+" FOR SELECT TO "+r.Platform+
			" USING (current_setting('"+db.SettingBypassRLS+"', true) = 'on')",
			"GRANT SELECT (tenant_id, id, shard, due_at, turn) ON "+table+" TO "+r.Platform)
		down = append(down, "DROP POLICY IF EXISTS "+policy, "REVOKE ALL ON "+table+" FROM "+r.Platform)
	}
	role, err := purge.Role(r.App)
	if err != nil {
		return nil, err
	}
	return []*goose.Migration{
		goose.NewGoMigration(20261227000000, execute(outbox.SchemaUp), execute(outbox.SchemaDown)), dek,
		goose.NewGoMigration(20261227000900, execute(strings.Join(up, ";\n")), execute(strings.
			Join(down, ";\n"))),
		goose.NewGoMigration(20261227000931, execute("REVOKE ALL ON notify_intake_repair FROM "+r.Platform+
			"; REVOKE UPDATE, DELETE, TRUNCATE ON notify_intake_repair FROM "+r.App), nil),
		goose.NewGoMigration(20270101060000,
			execute("CREATE POLICY rls_notify_intake_repair_purge ON notify_intake_repair FOR DELETE TO "+role+
				" USING (tenant_id = current_setting('app.tenant_id')::uuid)"),
			execute("DROP POLICY rls_notify_intake_repair_purge ON notify_intake_repair")),
	}, nil
}

func execute(statement string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("notify: 迁移: %w", err)
		}
		return nil
	}}
}

// PartitionSpecs 由迁移身份预建分区。撤销子表的默认授权，先确认所有租户均无未结依赖再分离。
func PartitionSpecs(pool *db.DB, r Roles) []db.PartitionSpec {
	privs := []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "TRIGGER", "REFERENCES"}
	specs := make([]db.PartitionSpec, 0, 5)
	for _, table := range []string{
		"notification", "notification_delivery", "inbox_message",
		"notify_attempt", "notify_receipt",
	} {
		specs = append(specs, db.PartitionSpec{
			Table: table, Retention: 90 * 24 * time.Hour, RLS: &db.RLSOptions{},
			Grants: []db.PartitionGrant{
				{Role: r.App, Revoke: true, Privileges: privs}, {
					Role: r.Platform, Revoke: true,
					Privileges: privs,
				},
			},
			BeforeDetach: func(ctx context.Context, start, end time.Time) (bool, error) {
				return canDetach(ctx, pool, start, end)
			},
		})
	}
	return specs
}

// 移除历史分区前只读平台租户最后一次已完成的巡检。迁移账号无需跨租户访问业务表。
// 未完成足够新的巡检或发现未结引用时保留分区。每次许可、观察的有效期均小于流水保留期。
func canDetach(ctx context.Context, pool *db.DB, _, end time.Time) (bool, error) {
	var safe bool
	err := pool.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		return pool.Conn(ctx).Raw(`SELECT coalesce((SELECT (oldest_pending IS NULL OR oldest_pending>=?)
 FROM notify_check WHERE tenant_id=? AND finished_at IS NOT NULL AND planned_date>=?::date
 ORDER BY planned_date DESC LIMIT 1),false)`, end, audit.PlatformTenantID, end.Add(90*24*time.Hour)).Scan(&safe).Error
	}, db.ReadOnly())
	return safe, err
}
