package purge

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/log"
)

// CoordinatorLease 由属主服务用与参与侧相同的选主租约提供。
type CoordinatorLease interface {
	FencingToken(context.Context) (uint64, error)
}

// LocalParticipant 使用与消息消费者相同的回源核实入口。
type LocalParticipant interface {
	Request(ctx context.Context, scope commonv1.PurgeScope, tenantID, id uuid.UUID) error
}

// Run 在选主回调中运行，单项故障由编排器延后重试，失主时退出。
func (c *Coordinator) Run(ctx context.Context, lease CoordinatorLease, local LocalParticipant) error {
	if lease == nil || local == nil {
		return errors.New("purge: 编排循环缺少租约或本地参与方")
	}
	ticker := c.opts.Clock.NewTicker(c.opts.Config.PollInterval)
	defer ticker.Stop()
	var nextTrim time.Time
	for {
		if err := c.poll(ctx, lease, local); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, leader.ErrNotLeader) {
				return err
			}
			log.From(ctx).ErrorContext(ctx, "清理编排轮询失败", log.Err(err))
		}
		if now := c.opts.Clock.Now(); !now.Before(nextTrim) {
			if err := c.trim(ctx, lease, now); err != nil {
				return err
			}
			nextTrim = now.Add(24 * time.Hour)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C():
		}
	}
}

type runKey struct {
	ID, TenantID, ProductID uuid.UUID
	Stage                   int
	Revision                int64
}

func (c *Coordinator) poll(ctx context.Context, lease CoordinatorLease, local LocalParticipant) error {
	var due []runKey
	err := c.opts.DB.InTx(ctx, func(ctx context.Context) error {
		return c.opts.DB.Conn(ctx).Raw(`SELECT id,tenant_id,product_id,stage,revision FROM purge_run
            WHERE scope=? AND state<>'completed' AND reason<>'RESIDUE_RECURRING' AND next_action_at<=?
            ORDER BY next_action_at,id LIMIT 100`, c.scopeName, c.opts.Clock.Now()).Scan(&due).Error
	}, db.TenantOptional(), db.ReadOnly())
	if err != nil {
		return fmt.Errorf("purge: 读取待推进记录: %w", err)
	}
	var failures []error
	for _, k := range due {
		if _, err = lease.FencingToken(ctx); err != nil {
			return err
		}
		if err = c.pollOne(ctx, k, local); err != nil && !errorx.IsReason(err, errorx.ReasonPurgeNotFound) {
			failures = append(failures, fmt.Errorf("purge: 推进 %s: %w", k.ID, errors.Join(err, c.deferFailed(ctx, k))))
		}
	}
	return errors.Join(failures...)
}

// 出错的任务不能占住到期队列的前一页。延后时重新核对版本，防止覆盖并发推进后的时间。
func (c *Coordinator) deferFailed(ctx context.Context, k runKey) error {
	delay := c.opts.Config.ResendMin
	if k.Stage == 0 {
		delay = c.opts.Config.ProductCheckInterval
	}
	return c.opts.DB.InTx(db.WithTenant(ctx, k.TenantID.String()), func(ctx context.Context) error {
		return c.opts.DB.Conn(ctx).Exec(`UPDATE purge_run SET next_action_at=?,revision=revision+1
			WHERE id=? AND tenant_id=? AND revision=? AND state<>'completed'`,
			c.opts.Clock.Now().Add(delay), k.ID, k.TenantID, k.Revision).Error
	})
}

func (c *Coordinator) pollOne(ctx context.Context, k runKey, local LocalParticipant) error {
	ctx = db.WithTenant(ctx, k.TenantID.String())
	if k.Stage == c.stageOf(c.opts.Service) {
		if err := local.Request(ctx, c.scope, k.TenantID, k.ID); err != nil {
			return fmt.Errorf("登记本地清理任务: %w", err)
		}
	}
	var empty bool
	var err error
	if k.Stage == 0 {
		empty, err = c.opts.ProductEmpty(ctx, k.TenantID, k.ProductID)
		if err != nil {
			return fmt.Errorf("检查产品剩余设备: %w", err)
		}
	}
	return c.opts.DB.InTx(ctx, func(ctx context.Context) error {
		r, err := c.lockRun(ctx, k.ID.String(), k.TenantID.String())
		if err != nil {
			return err
		}
		now := c.opts.Clock.Now()
		if r.State == "completed" || r.Stage != k.Stage || r.NextActionAt.After(now) {
			return nil
		}
		if r.Stage == 0 {
			return c.productCheck(ctx, &r, now, empty)
		}
		if r.State != "running" {
			return nil
		}
		return c.advance(ctx, &r, now, true)
	})
}

func (c *Coordinator) productCheck(ctx context.Context, r *runRow, now time.Time, empty bool) error {
	if empty {
		return c.begin(ctx, r, 1, now, "")
	}
	if !now.Before(r.CreatedAt.Add(c.opts.Config.DeviceWaitTimeout)) {
		r.State, r.Reason = "suspended", "DEVICES_REMAIN"
	}
	r.NextActionAt = now.Add(c.opts.Config.ProductCheckInterval)
	return c.save(ctx, r)
}

// trim 按运行记录分批清理，不回收尚未物理清除设备行的批次。
func (c *Coordinator) trim(ctx context.Context, lease CoordinatorLease, now time.Time) error {
	const limit = 50
	for {
		if _, err := lease.FencingToken(ctx); err != nil {
			return err
		}
		var n int64
		err := c.opts.DB.InTx(ctx, func(ctx context.Context) error {
			result := c.opts.DB.Conn(ctx).Exec(`WITH expired AS (
                SELECT id,tenant_id FROM purge_run
                WHERE scope=? AND state='completed' AND completed_at<=?
                  AND (scope<>'device_batch' OR finalized_at IS NOT NULL)
                ORDER BY completed_at,id LIMIT ? FOR UPDATE SKIP LOCKED
            ), receipts AS (
                DELETE FROM purge_receipt p USING expired e WHERE p.purge_id=e.id AND p.tenant_id=e.tenant_id
            ) DELETE FROM purge_run r USING expired e WHERE r.id=e.id AND r.tenant_id=e.tenant_id`,
				c.scopeName, now.Add(-c.opts.Config.RunRetention), limit)
			n = result.RowsAffected
			return result.Error
		}, db.TenantOptional())
		if err != nil {
			return fmt.Errorf("purge: 清理过期编排记录: %w", err)
		}
		if n < limit {
			return nil
		}
	}
}

// Reopen 在恢复备份、隔离旧执行器后使用，participant 为空时重做全部参与方。
// 每个租户各自提交，失败后调用方可以用相同参数重跑，已处理的只多用一个轮次。
//
// 未结束的清理中，只有所选参与方在备份时刻之前已完成本轮的不需要重做。没有回执不代表没有执行：
// 参与方可能已登记许可并删完外部存储，恢复后这些记录都不在了，再查为空会误报零删除。
// 阶段 0 是等待设备归零的产品，包括等待超时挂起的，任何参与方都没有执行，重开会绕过归零检查。
func (c *Coordinator) Reopen(ctx context.Context, since time.Time, participant string) (int, error) {
	if since.IsZero() || (participant != "" && !jobRoute(c.scope).allows(participant)) {
		return 0, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "备份时刻或参与方无效")
	}
	total := 0
	var after uuid.UUID
	for {
		var keys []runKey
		err := c.opts.DB.InTx(ctx, func(ctx context.Context) error {
			return c.opts.DB.Conn(ctx).Raw(`SELECT r.id,r.tenant_id,r.revision FROM purge_run r
                WHERE r.id>? AND r.scope=? AND (
                  (r.state='completed' AND r.completed_at>?) OR
                  (r.state IN ('running','suspended') AND r.stage>0 AND NOT EXISTS (
                    SELECT 1 FROM purge_receipt p WHERE p.purge_id=r.id AND p.tenant_id=r.tenant_id
                      AND p.round=r.round AND p.participant=? AND p.state='completed' AND p.reported_at<=?)))
                ORDER BY r.id LIMIT 100`, after, c.scopeName, since, participant, since).Scan(&keys).Error
		}, db.TenantOptional(), db.ReadOnly())
		if err != nil {
			return total, fmt.Errorf("purge: 查找恢复范围: %w", err)
		}
		if len(keys) == 0 {
			return total, nil
		}
		for _, k := range keys {
			if err := c.reopenOne(ctx, k, participant); err != nil {
				return total, err
			}
			total++
			after = k.ID
		}
	}
}

func (c *Coordinator) reopenOne(ctx context.Context, k runKey, participant string) error {
	return c.opts.DB.InTx(db.WithTenant(ctx, k.TenantID.String()), func(ctx context.Context) error {
		r, err := c.lockRun(ctx, k.ID.String(), k.TenantID.String())
		if err != nil {
			return err
		}
		if r.Revision != k.Revision {
			return errorx.Aborted(errorx.ReasonConflict, "清理进度已变化，请核对清理开关后重试")
		}
		return c.restart(ctx, &r, participant, "reopened")
	})
}

func (c *Coordinator) restart(ctx context.Context, r *runRow, participant, action string) error {
	r.Round++
	r.FirstRound = r.Round
	r.StartedAt, r.CompletedAt = nil, nil
	if err := c.begin(ctx, r, 1, c.opts.Clock.Now(), participant); err != nil {
		return err
	}
	return c.recorder.Record(ctx, c.opts.DB.Conn(ctx), audit.Entry{
		TenantID: r.TenantID.String(), Entity: "purge", Action: action,
		ResourceType: c.opts.Service + ".iot/Purge", ResourceName: "purges/" + r.ID.String(),
	})
}
