// Package migrations 提供定时器、事务发件箱和按角色配置的 RLS 迁移。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 是嵌入服务二进制的 goose SQL 迁移。
//
//go:embed *.sql
var FS embed.FS

// Roles 分别指定租户事务和平台扫描使用的账号。
type Roles struct {
	App, Platform string
}

// GoMigrations 注册基础设施表和按部署角色授予的最小权限（PG-48）。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	if r.App == r.Platform {
		return nil, errors.New("scheduler: 应用账号和平台账号不能相同")
	}
	if err := db.ValidateIdentifier(r.App); err != nil {
		return nil, fmt.Errorf("scheduler: 应用账号: %w", err)
	}
	policy, err := db.EnableRLS("timer", db.RLSOptions{PlatformRole: r.Platform})
	if err != nil {
		return nil, fmt.Errorf("scheduler: 平台账号: %w", err)
	}
	if r.Platform == "" {
		return nil, errors.New("scheduler: 平台账号不能为空")
	}
	up := policy + fmt.Sprintf(`
 REVOKE ALL ON timer FROM %[1]s, %[2]s;
 REVOKE ALL ON mq_inbox, mq_outbox FROM %[2]s;
 GRANT SELECT, INSERT, UPDATE, DELETE ON timer TO %[1]s;
 GRANT SELECT, UPDATE (state, ended_at, updated_at, updated_by) ON timer TO %[2]s;
 `, r.App, r.Platform)
	down := fmt.Sprintf(`
 REVOKE ALL ON timer FROM %s;
 DROP POLICY IF EXISTS rls_timer_platform ON timer;
 DROP POLICY IF EXISTS rls_timer_tenant ON timer;
 `, r.Platform)
	cron, err := cronAccess(r)
	if err != nil {
		return nil, err
	}
	receipts, err := receiptMigrations(r)
	if err != nil {
		return nil, err
	}
	return slices.Concat([]*goose.Migration{
		goose.NewGoMigration(20261224161000, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		goose.NewGoMigration(20261224161002, exec(up), exec(down)),
		cron,
	}, receipts), nil
}

// receiptMigrations 先授权登记回执表，再删除它。该表没有调用方写入（ADR-0083），已合入的迁移不能删改（PG-52）。
// 回退删表时按建表迁移的原文恢复空表与授权，更早的迁移仍能逐个回退。
func receiptMigrations(r Roles) ([]*goose.Migration, error) {
	policy, err := db.EnableRLS("timer_receipt", db.RLSOptions{PlatformRole: r.Platform})
	if err != nil {
		return nil, err
	}
	revoke := fmt.Sprintf("REVOKE ALL ON timer_receipt FROM %s, %s;\n", r.App, r.Platform)
	up := policy + revoke + fmt.Sprintf(`
 GRANT SELECT, INSERT, DELETE,
    UPDATE (outcome, current_version, fire_id, expires_at, updated_at, updated_by) ON timer_receipt TO %s;
 GRANT SELECT (id, tenant_id, shard, expires_at) ON timer_receipt TO %s;
 `, r.App, r.Platform)
	down := revoke + `
 DROP POLICY IF EXISTS rls_timer_receipt_platform ON timer_receipt;
 DROP POLICY IF EXISTS rls_timer_receipt_tenant ON timer_receipt;`
	table, err := FS.ReadFile("20261229141000_create_timer_receipt.sql")
	if err != nil {
		return nil, err
	}
	create, _, _ := strings.Cut(string(table), "-- +goose Down")
	return []*goose.Migration{
		goose.NewGoMigration(20261229141001, exec(up), exec(down)),
		goose.NewGoMigration(20270101111241, exec("DROP TABLE timer_receipt"), exec(create+up)),
	}, nil
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("scheduler: 执行迁移: %w", err)
		}
		return nil
	}}
}
