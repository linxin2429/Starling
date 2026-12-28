package migrations

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
)

// Ready 在启动消费者和服务端口前确认已完成必需迁移、当月分区已挂载且父子表均强制租户隔离。
func Ready(ctx context.Context, pool *db.DB, at time.Time) error {
	var complete, partition bool
	err := pool.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		return pool.Conn(ctx).Raw(`SELECT
			EXISTS (SELECT 1 FROM goose_db_version WHERE version_id=? AND is_applied),
			EXISTS (SELECT 1 FROM pg_inherits i
				JOIN pg_class p ON p.oid=i.inhparent
				JOIN pg_class c ON c.oid=i.inhrelid
				WHERE p.oid='alarm_record'::regclass AND c.relname=? AND NOT i.inhdetachpending
				AND c.relrowsecurity AND c.relforcerowsecurity AND p.relrowsecurity AND p.relforcerowsecurity)`,
			schemaVersion, db.PartitionName("alarm_record", at.UTC())).Row().Scan(&complete, &partition)
	}, db.ReadOnly())
	if err != nil {
		return fmt.Errorf("alarm: 检查迁移和当前分区: %w", err)
	}
	if !complete || !partition {
		return errors.New("alarm: 请完成必需迁移并预建当前告警流水分区")
	}
	return nil
}
