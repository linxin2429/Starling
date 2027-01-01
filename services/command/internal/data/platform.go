package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// 结果未知的服务调用不能再次下发，期满前不需要领取。参数为早于此刻写出即期满的时间。
const settled = ` AND (command.unconfirmed_at IS NULL OR command.unconfirmed_at<=?
    OR command.method NOT LIKE 'thing.service.%')`

// Scan 每批只返回推进任务所需的标识、模式和游标。所有写操作随后切回指定租户。
func (r *Repository) Scan(ctx context.Context, kind string, after biz.Pending, cutoff, now time.Time, limit int,
) ([]biz.Pending, error) {
	var rows []biz.Pending
	err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
		query, order, key := "", "created_at", "id"
		args := []any{cutoff}
		switch kind {
		case biz.SweepDeadline:
			order = "deadline_at"
			query = `SELECT tenant_id,id,mode,deadline_at FROM command
                WHERE state IN ('created','queued','sent','delivered') AND deadline_at<?`
		case biz.SweepCreated:
			query = `SELECT tenant_id,id,mode,created_at FROM command WHERE state='created'
                AND mode='async' AND created_at<? AND (dispatch_until IS NULL OR dispatch_until<=?) ` +
				readyForQueue + settled
			args = append(args, now, now.Add(-rulecommand.RetryWindow))
		case biz.SweepResend:
			order = "next_at"
			query = `SELECT tenant_id,id,'',next_at FROM command_resend_cursor WHERE next_at<=?`
		case biz.SweepRule:
			order, key = "review_at", "command_id"
			query = `SELECT tenant_id,command_id,'',review_at FROM command_rule_action
     WHERE review_at IS NOT NULL AND review_at<=?`
		case biz.SweepRuleCleanup:
			key = "command_id"
			query = `SELECT tenant_id,command_id,'',created_at FROM command_rule_action
     WHERE finished_at IS NOT NULL AND created_at<?`
		case biz.SweepBroadcast:
			query = `SELECT tenant_id,id,'',created_at FROM broadcast WHERE audited_at IS NULL AND created_at<?`
		default:
			return errors.New("command: 未登记的终结任务")
		}
		if !after.At.IsZero() {
			query += " AND (" + order + "," + key + ")>(?,?)"
			args = append(args, after.At, after.ID)
		}
		query += " ORDER BY " + order + "," + key + " LIMIT ?"
		var err error
		rows, err = collect(tx.Raw(query, append(args, limit)...), func(row scanner, p *biz.Pending) error {
			return row.Scan(&p.TenantID, &p.ID, &p.Mode, &p.At)
		})
		return err
	}, db.ReadOnly())
	return rows, err
}

// Purge 删除超过保留时间的幂等键。每个事务最多 100 行，仅访问平台账号获授的两列。
func (r *Repository) Purge(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	var count int64
	for count < int64(limit) {
		batch := min(100, int64(limit)-count)
		var n int64
		err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
			res := tx.Exec(`DELETE FROM command_request WHERE id IN (
                SELECT id FROM command_request WHERE created_at<? ORDER BY created_at,id LIMIT ?)`, cutoff, batch)
			n = res.RowsAffected
			return res.Error
		})
		if err != nil {
			return count, err
		}
		count += n
		if n < batch {
			break
		}
	}
	return count, nil
}

// QueuePage 跨租户读取队列定位、会话和修复条件所需列，绝不读取报文和参数。
func (r *Repository) QueuePage(ctx context.Context, after biz.Ref, limit int) ([]biz.Command, error) {
	var rows []biz.Command
	err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
		query := tx.Raw(`SELECT tenant_id,device_id,id,product_id,product_key,device_name,created_at,
            deadline_at,dispatch_until,updated_at,attempts,method,unconfirmed_at FROM command
            WHERE state='queued' `+readyForQueue+` AND (tenant_id,device_id,id)>(?,?,?)
            ORDER BY tenant_id,device_id,id LIMIT ?`, after.TenantID, after.DeviceID, after.ID, limit)
		var err error
		rows, err = collect(query, func(row scanner, c *biz.Command) error {
			var lease, unconfirmed sql.NullTime
			err := row.Scan(&c.TenantID, &c.DeviceID, &c.ID, &c.ProductID, &c.ProductKey, &c.DeviceName,
				&c.CreatedAt, &c.Deadline, &lease, &c.UpdatedAt, &c.Attempts, &c.Method, &unconfirmed)
			c.DispatchUntil, c.UnconfirmedAt = lease.Time, unconfirmed.Time
			return err
		})
		return err
	}, db.ReadOnly())
	return rows, err
}

// RepairTrigger 原子检查队列行与待登记意图，恢复丢失的重试触发点。
func (r *Repository) RepairTrigger(ctx context.Context, c biz.Command, now, fire time.Time) (bool, error) {
	changed := false
	err := r.tenant(ctx, c.TenantID, func(_ context.Context, tx *gorm.DB) error {
		res := tx.Exec(`UPDATE command SET attempts=attempts+1,updated_at=?,updated_by=?
            WHERE tenant_id=? AND device_id=? AND id=? AND created_at=? AND attempts=?
            AND state='queued' AND updated_at<? AND deadline_at>? AND (dispatch_until IS NULL OR dispatch_until<=?)
            `+readyForQueue+settled+`
            AND NOT EXISTS (SELECT 1 FROM command_timer_intent i WHERE i.tenant_id=command.tenant_id
                AND i.kind='retry' AND i.timer_key=? AND i.operation='schedule' AND i.quarantined_at IS NULL)`,
			now, system, c.TenantID, c.DeviceID, c.ID, c.CreatedAt, c.Attempts,
			now.Add(-3*time.Minute), now, now, now.Add(-rulecommand.RetryWindow), c.ID.String())
		changed = res.RowsAffected == 1
		if res.Error != nil || !changed {
			return res.Error
		}
		return r.insertIntent(tx, biz.Intent{
			TenantID: c.TenantID, Kind: biz.TimerRetry, Key: c.ID.String(), Version: c.Attempts + 1, FireAt: fire,
		})
	})
	return changed, err
}
