package purge

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
)

type runRow struct {
	ID, TenantID, ProductID                uuid.UUID
	State, Reason                          string
	Round, FirstRound, Attempt             int32
	Stage                                  int
	Revision                               int64
	CreatedAt, RequestTime, NextActionAt   time.Time
	StartedAt, StageStartedAt, CompletedAt *time.Time
}

func isMissingRun(err error) bool { return errors.Is(err, sql.ErrNoRows) }

func (c *Coordinator) lockRun(ctx context.Context, id, tenant string) (runRow, error) {
	var r runRow
	err := c.opts.DB.Conn(ctx).Raw(`SELECT id,tenant_id,product_id,state,reason,stage,round,first_round,
        attempt,next_action_at,created_at,started_at,stage_started_at,completed_at,revision
        FROM purge_run WHERE id=? AND tenant_id=? AND scope=? FOR UPDATE`, id, tenant, c.scopeName).
		Row().Scan(&r.ID, &r.TenantID, &r.ProductID, &r.State, &r.Reason, &r.Stage, &r.Round, &r.FirstRound,
		&r.Attempt, &r.NextActionAt, &r.CreatedAt, &r.StartedAt, &r.StageStartedAt, &r.CompletedAt, &r.Revision)
	if isMissingRun(err) {
		return r, runNotFound()
	}
	if err != nil {
		return r, fmt.Errorf("purge: 锁定运行记录: %w", err)
	}
	return r, nil
}

// save 只在同一事务取得 purge_run 行锁后调用。保留已完成批次的设备行清除标记。
func (c *Coordinator) save(ctx context.Context, r *runRow) error {
	result := c.opts.DB.Conn(ctx).Exec(`UPDATE purge_run SET state=?,reason=?,stage=?,round=?,first_round=?,
        attempt=?,next_action_at=?,started_at=?,stage_started_at=?,completed_at=?,revision=revision+1
        WHERE id=? AND tenant_id=? AND scope=?`,
		r.State, r.Reason, r.Stage, r.Round, r.FirstRound, r.Attempt, r.NextActionAt, r.StartedAt, r.StageStartedAt,
		r.CompletedAt, r.ID, r.TenantID, c.scopeName)
	if result.Error != nil {
		return fmt.Errorf("purge: 保存运行记录: %w", result.Error)
	}
	if result.RowsAffected != 1 {
		return runNotFound()
	}
	return nil
}

type receiptState struct {
	Participant          string
	Stage                int
	State                string
	ReportedAt           *time.Time
	ZeroDeletionVerified bool
}

type stageSummary struct {
	done, verified, resend bool
	deadline               time.Time
}

func (c *Coordinator) summary(ctx context.Context, r *runRow, now time.Time) (stageSummary, error) {
	var rows []receiptState
	err := c.opts.DB.Conn(ctx).Raw(`SELECT participant,stage,state,reported_at,zero_deletion_verified
        FROM purge_receipt WHERE purge_id=? AND tenant_id=? AND round=? AND stage<=?`,
		r.ID, r.TenantID, r.Round, r.Stage).Scan(&rows).Error
	if err != nil {
		return stageSummary{}, fmt.Errorf("purge: 读取本轮回执: %w", err)
	}
	// 轮次内参与方唯一，核对完整名单后才能将全部完成作为推进依据。
	expected := 0
	for _, group := range c.stages[:r.Stage] {
		expected += len(group)
	}
	if len(rows) != expected {
		return stageSummary{}, errors.New("purge: 阶段回执数量不完整")
	}
	s := stageSummary{done: true, verified: true}
	for _, row := range rows {
		if c.stageOf(row.Participant) != row.Stage || (row.Stage < r.Stage && row.State != "completed") {
			return stageSummary{}, errors.New("purge: 当前轮次与参与方的执行阶段不符")
		}
		if !row.ZeroDeletionVerified {
			s.verified = false
		}
		if row.State != "completed" {
			s.done = false
			s.heartbeat(row.ReportedAt, now)
		}
	}
	return s, nil
}

func (s *stageSummary) heartbeat(last *time.Time, now time.Time) {
	if last == nil || !last.Add(2*time.Hour).After(now) {
		s.resend = true
		return
	}
	deadline := last.Add(2 * time.Hour)
	if s.deadline.IsZero() || deadline.Before(s.deadline) {
		s.deadline = deadline
	}
}

// advance 在完成回执或选主轮询中调用，阶段变更与新阶段的通知同事务。
func (c *Coordinator) advance(ctx context.Context, r *runRow, now time.Time, poll bool) error {
	s, err := c.summary(ctx, r, now)
	if err != nil {
		return err
	}
	if !s.done {
		if !poll {
			return nil
		}
		return c.reschedule(ctx, r, now, s)
	}
	if r.Stage == len(c.stages) {
		r.State, r.CompletedAt = "completed", &now
		if err := c.save(ctx, r); err != nil {
			return err
		}
		if c.scopeName == "tenant" {
			return c.opts.CompleteTenant(ctx, r.ID, r.Round)
		}
		return nil
	}
	if c.scopeName == "tenant" && r.Stage == 2 && (r.Round == r.FirstRound || !s.verified) {
		if r.Round-r.FirstRound >= 2 {
			r.State, r.Reason = "suspended", "RESIDUE_RECURRING"
			return c.save(ctx, r)
		}
		r.Round++
		return c.begin(ctx, r, 1, now, "")
	}
	return c.begin(ctx, r, r.Stage+1, now, "")
}

func (c *Coordinator) reschedule(ctx context.Context, r *runRow, now time.Time, s stageSummary) error {
	if r.StageStartedAt == nil {
		return errors.New("purge: 当前阶段缺少开始时间")
	}
	firstResend := r.StageStartedAt.Add(c.opts.Config.ResendMin)
	switch {
	case s.resend && now.Before(firstResend):
		r.NextActionAt = firstResend
	case s.resend:
		r.Attempt++
		r.NextActionAt = now.Add(c.backoff(r.Attempt))
		if err := c.publish(ctx, *r, now); err != nil {
			return err
		}
	default:
		r.NextActionAt = s.deadline
	}
	return c.save(ctx, r)
}

func (c *Coordinator) begin(ctx context.Context, r *runRow, stage int, now time.Time, reopen string) error {
	oldStage := r.Stage
	r.State, r.Reason, r.Stage, r.Attempt = "running", "", stage, 1
	r.StageStartedAt = &now
	r.NextActionAt = c.firstCheck(stage, now)
	if r.StartedAt == nil {
		r.StartedAt = &now
	}
	// 产品等待设备归零时已预建第一轮。重做轮只补阶段 1、2，最后阶段另行建立。
	if (stage == 1 && oldStage != 0) || stage == 3 {
		if err := c.receipts(ctx, *r, reopen); err != nil {
			return err
		}
	}
	if err := c.save(ctx, r); err != nil {
		return err
	}
	if err := c.publish(ctx, *r, now); err != nil {
		return err
	}
	// 指定参与者重开时，首轮可能有整个阶段都沿用原结果，不能等不存在的回执。
	if reopen != "" {
		return c.advance(ctx, r, now, false)
	}
	return nil
}

func (c *Coordinator) backoff(attempt int32) time.Duration {
	delay := c.opts.Config.ResendMin
	for i := int32(1); i < attempt && delay < c.opts.Config.ResendMax; i++ {
		delay = min(delay*2, c.opts.Config.ResendMax)
	}
	return delay
}

// Resume 仅恢复三轮仍不能证明零删除的租户。排查原因后，从新首轮执行完整清单。
func (c *Coordinator) Resume(ctx context.Context, tenantID, purgeID uuid.UUID) error {
	return c.opts.DB.InTx(db.WithTenant(ctx, tenantID.String()), func(ctx context.Context) error {
		r, err := c.lockRun(ctx, purgeID.String(), tenantID.String())
		if err != nil {
			return err
		}
		if c.scopeName != "tenant" || r.State != "suspended" || r.Reason != "RESIDUE_RECURRING" {
			return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "当前清理不可人工恢复")
		}
		return c.restart(ctx, &r, "", "resumed")
	})
}
