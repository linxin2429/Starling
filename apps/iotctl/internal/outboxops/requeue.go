package outboxops

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// Record 只承载隔离时的元数据，不读取载荷、头部或可能含敏感内容的 last_error。
type Record struct {
	ID       uuid.UUID `json:"id"`
	Attempts int       `json:"attempts"`
	DeadAt   time.Time `json:"deadAt"`
}

// Run 预览或一次性恢复隔离记录。成功返回实际命中的记录，零匹配不产生写入。
func Run(ctx context.Context, cfg Config, r Request, strict bool) ([]Record, error) {
	ids, err := r.validate()
	if err != nil {
		return nil, err
	}
	conf, err := cfg.connection(r.Service, strict)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := db.Open(ctx, conf)
	if err != nil {
		return nil, fmt.Errorf("outbox: 打开服务库: %w", safeError(err))
	}
	defer conn.Close()
	return r.runTx(ctx, conn, ids)
}

func (r Request) runTx(ctx context.Context, conn *db.DB, ids []uuid.UUID) ([]Record, error) {
	opts := []db.TxOption{db.WithMaxRetries(0)}
	if !r.Execute {
		opts = append(opts, db.ReadOnly())
	}
	if r.Platform {
		// 仅处理 tenant_id IS NULL 的基础设施记录，不启用平台账号或绕过 RLS。
		opts = append(opts, db.TenantOptional())
	} else {
		ctx = db.WithTenant(ctx, r.TenantID)
	}
	var records []Record
	err := conn.InTx(ctx, func(ctx context.Context) error {
		tx := conn.Conn(ctx)
		if err := verifyLogin(tx, r.Service); err != nil {
			return err
		}
		var err error
		records, err = r.selectRecords(tx, ids)
		if err != nil || !r.Execute {
			return err
		}
		return restore(ctx, tx, records)
	}, opts...)
	if err != nil {
		return nil, fmt.Errorf("outbox: %w", safeError(err))
	}
	return records, nil
}

// verifyLogin 复核实际登录身份，拒绝角色切换、管理员与被额外授予其他角色的账号。
func verifyLogin(tx *gorm.DB, service string) error {
	if err := tx.Exec("SET LOCAL search_path = pg_catalog, public, pg_temp").Error; err != nil {
		return err
	}
	const query = `SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_roles r
		WHERE r.rolname = current_user AND current_user = session_user
			AND current_database() = ? AND r.rolname = ?
			AND r.rolcanlogin AND NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole
			AND NOT r.rolreplication AND NOT r.rolbypassrls
			AND NOT has_database_privilege(current_database(), 'CREATE')
			AND NOT has_schema_privilege('public', 'CREATE')
			AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = r.oid)
			AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class
				WHERE oid = 'public.mq_outbox'::regclass AND relowner = r.oid)
	)`
	var allowed bool
	if err := tx.Raw(query, "iot_"+service, service+"_app").Row().Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return rejected("实际数据库、登录角色或角色权限不符合 PG-03")
	}
	return nil
}

func (r Request) selectRecords(tx *gorm.DB, ids []uuid.UUID) ([]Record, error) {
	q := tx.Table("public.mq_outbox").Select("id", "attempts", "dead_at").
		Where("published_at IS NULL AND dead_at IS NOT NULL")
	if r.Platform {
		q = q.Where("tenant_id IS NULL")
	} else {
		q = q.Where("tenant_id = ?", r.TenantID)
	}
	if !r.All {
		q = q.Where("id = ANY(?)", db.Array(ids))
	}
	if r.Execute {
		q = q.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	rows := make([]Record, 0)
	if err := q.Order("id").Limit(maxBatch + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) > maxBatch {
		return nil, rejected("隔离记录超过 1000 条，请改用 --id 分批操作")
	}
	return rows, nil
}

func restore(ctx context.Context, tx *gorm.DB, records []Record) error {
	// 底层 Requeue 把空切片解释成全库。没有锁定记录时绝不能调用它。
	if len(records) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(records))
	for i, rec := range records {
		ids[i] = rec.ID
	}
	n, err := outbox.Requeue(ctx, tx, ids...)
	if err != nil {
		return err
	}
	if n != int64(len(ids)) {
		return rejected("更新数与锁定记录数不匹配，拒绝提交")
	}
	return nil
}

// rejected 只用于本包产生的固定诊断。驱动和服务端的错误原文可能回显凭据或事件内容。
type rejected string

func (e rejected) Error() string { return string(e) }

func safeError(err error) error {
	if e, ok := errors.AsType[rejected](err); ok {
		return e
	}
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	if code := db.SQLState(err); regexp.MustCompile(`^[0-9A-Z]{5}$`).MatchString(code) {
		return fmt.Errorf("数据库操作失败，SQLSTATE %s", code)
	}
	return errors.New("数据库操作失败，请核对主库地址、凭据、授权和事务结果")
}
