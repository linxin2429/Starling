package dispatch

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"

	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// 持久状态变更和指标使用同一个抢占条件。事务重试重新创建此缓冲，提交失败不发布。
type (
	measurementsKey struct{}
	measurements    []func(context.Context)
)

func onCommit(ctx context.Context, f func(context.Context)) {
	if batch, ok := ctx.Value(measurementsKey{}).(*measurements); ok {
		*batch = append(*batch, f)
	}
}

func (s *Store) measureAttempt(ctx context.Context, d *record, op biz.Operation, result biz.Result) {
	name := string(op)
	if d.Purpose == "VERIFY" && op == biz.Send {
		name = "verify"
	}
	channel := string(d.Channel)
	onCommit(ctx, func(ctx context.Context) { s.metrics.Attempt(ctx, channel, name, string(result)) })
}

func (s *Store) measureReceipt(ctx context.Context, d *record, result string) {
	channel := string(d.Channel)
	onCommit(ctx, func(ctx context.Context) { s.metrics.Receipt(ctx, channel, result) })
}

const dispatchSLO = 5 * time.Second

func (d *record) sliDue() any {
	if d.Purpose != "BUSINESS" {
		return nil
	}
	return d.EligibleAt.Add(dispatchSLO)
}

func (s *Store) measureSLI(ctx context.Context, d *record, started time.Time) error {
	if d.SLIRecorded || d.Purpose != "BUSINESS" {
		return nil
	}
	now := s.now()
	due := d.EligibleAt.Add(dispatchSLO)
	result := "ok"
	switch {
	case d.State == "SUPPRESSED":
		result = "excluded"
		started = now
	case started.IsZero() && !now.Before(due):
		result = "timeout"
		started = now
	case started.IsZero() && d.State == "":
		return nil
	case started.IsZero():
		result = "error"
		started = now
	case started.After(due):
		result = "timeout"
	}
	elapsed := max(started.Sub(d.EligibleAt), 0)
	q := s.db.Conn(ctx).Exec(`UPDATE notify_dispatch SET sli_result=?,sli_elapsed_us=?,sli_settled_at=?,
		updated_at=?,updated_by='notify' WHERE tenant_id=? AND id=? AND sli_settled_at IS NULL`,
		result, elapsed.Microseconds(), now, now, d.TenantID, d.DispatchID)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	d.SLIRecorded = true
	if q.RowsAffected == 0 || result == "excluded" {
		return nil
	}
	members := d.MemberCount
	onCommit(ctx, func(ctx context.Context) {
		for range members {
			s.metrics.SLI(ctx, "dispatch", result == "ok")
		}
	})
	return nil
}

// 超时分母可由巡检先结算。真实时延只在首次确认业务字节写出后采样，迟报不能重算 SLO。
func (s *Store) measureStart(ctx context.Context, d *record, started time.Time) error {
	if started.IsZero() || d.Purpose != "BUSINESS" {
		return nil
	}
	q := s.db.Conn(ctx).Exec(`UPDATE notify_dispatch SET first_started_at=?,updated_at=?,updated_by='notify'
		WHERE tenant_id=? AND id=? AND first_started_at IS NULL`, started, s.now(), d.TenantID, d.DispatchID)
	if q.Error != nil || q.RowsAffected == 0 {
		return db.MapError(q.Error)
	}
	elapsed := max(started.Sub(d.EligibleAt), 0)
	result, channel := "ok", string(d.Channel)
	if elapsed > dispatchSLO {
		result = "timeout"
	}
	onCommit(ctx, func(ctx context.Context) { s.metrics.Dispatch(ctx, channel, result, elapsed) })
	return nil
}

// 未获许可、重试等待或出口停用也可能错过截止时刻。已处于写出窗口的尝试由回报或失联回收结算。
func (s *Store) timeoutSLIs(ctx context.Context, t string, at time.Time) error {
	var rows []record
	q := s.db.Conn(ctx).Raw(`SELECT d.tenant_id,d.id AS dispatch_id,d.protocol AS channel,d.purpose,d.member_count,
		d.eligible_at,d.state FROM notify_dispatch d
		WHERE d.tenant_id=? AND d.sli_settled_at IS NULL AND d.sli_due_at<=?
		AND NOT EXISTS (SELECT 1 FROM notify_dispatch_work w WHERE w.tenant_id=d.tenant_id AND w.dispatch_id=d.id
		AND w.state='SENDING') ORDER BY d.sli_due_at,d.id LIMIT 64 FOR UPDATE OF d SKIP LOCKED`, t, at).Scan(&rows)
	if q.Error != nil {
		return db.MapError(q.Error)
	}
	for i := range rows {
		if err := s.measureSLI(ctx, &rows[i], time.Time{}); err != nil {
			return err
		}
	}
	return nil
}
