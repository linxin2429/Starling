package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Enqueue 一个业务代只有一个工作项。提前唤醒不延后原计划，也不复活旧领取者。
func (r *Repository) Enqueue(ctx context.Context, kind, target string, version int64, due time.Time) error {
	now := r.now()
	return r.tx(ctx).Exec(`INSERT INTO alarm_work AS w
	(id,tenant_id,kind,target_id,version,generation,attempt,due_at,last_reason,
 created_at,updated_at,created_by,updated_by)
	VALUES(?,?,?,?,?,0,0,?,'',?,?,?,?) ON CONFLICT (tenant_id,kind,target_id,version) DO UPDATE
	SET due_at=least(w.due_at,excluded.due_at),generation=w.generation+1,
 lease_until=NULL,updated_at=excluded.updated_at,
	attempt=CASE WHEN w.due_at IS NULL THEN 0 ELSE w.attempt END,
	created_at=CASE WHEN w.due_at IS NULL THEN excluded.created_at ELSE w.created_at END,
	cursor_id=CASE WHEN w.due_at IS NULL THEN NULL ELSE w.cursor_id END`,
		r.id(), tenantID(ctx), kind, target, version, due, now, now, system, system).Error
}

func (r *Repository) tenants(ctx context.Context, scope, query string, args ...any) ([]string, error) {
	var ids []string
	err := r.scan(ctx, scope, &ids, query, args...)
	return ids, err
}

const claimSQL = `WITH ready AS (
	SELECT id FROM alarm_work WHERE tenant_id=? AND due_at<=? AND (lease_until IS NULL OR lease_until<=?)
	ORDER BY due_at,id LIMIT ? FOR UPDATE SKIP LOCKED)
UPDATE alarm_work w SET generation=w.generation+1,attempt=w.attempt+1,lease_until=?,updated_at=?
FROM ready WHERE w.id=ready.id AND w.tenant_id=?
RETURNING w.id,w.tenant_id,w.kind,w.target_id,w.version,w.generation,w.attempt,w.created_at,w.due_at,w.lease_until,
	w.last_reason,coalesce(w.cursor_id::text,'')`

func scanWork(row scanner) (biz.Work, error) {
	var w biz.Work
	err := row.Scan(&w.ID, &w.TenantID, &w.Kind, &w.TargetID, &w.Version, &w.Generation, &w.Attempt,
		&w.CreatedAt, &w.Due, &w.LeaseUntil, &w.LastReason, &w.Cursor)
	return w, err
}

// Claim 先只读就绪租户，再在各租户独立事务内轮流领取，禁止跨租户抢锁写入。
func (r *Repository) Claim(ctx context.Context, at time.Time, lease time.Duration, limit int) ([]biz.Work, error) {
	ids, err := r.tenants(ctx, "due", `SELECT tenant_id FROM alarm_work WHERE due_at<=? AND
	(lease_until IS NULL OR lease_until<=?) GROUP BY tenant_id ORDER BY min(due_at),tenant_id LIMIT ?`, at, at, limit)
	if err != nil {
		return nil, err
	}
	var result []biz.Work
	for index, tid := range ids {
		size := max(1, (limit-len(result))/(len(ids)-index))
		err := r.InTx(ctx, tid, func(ctx context.Context) error {
			rows, err := collect(r.tx(ctx).Raw(claimSQL, tid, at, at, size, at.Add(lease), at, tid), scanWork)
			if err != nil {
				return err
			}
			result = append(result, rows...)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// HoldsLease 工作提交前锁定当前领取代，丢失租约时外部响应不得落库。
func (r *Repository) HoldsLease(ctx context.Context, w biz.Work, at time.Time) (bool, error) {
	var ok bool
	err := r.tx(ctx).Raw(`SELECT true FROM alarm_work WHERE tenant_id=? AND id=? AND generation=?
		AND lease_until>? AND due_at IS NOT NULL FOR UPDATE`, tenantID(ctx), w.ID, w.Generation, at).Row().Scan(&ok)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return ok, err
}

// FinishWork 清除领取状态。正常推进时重新开始退避计数，故障时保留失败级次。
func (r *Repository) FinishWork(ctx context.Context, w biz.Work, next time.Time, reason string) error {
	at := r.now()
	attempt := w.Attempt
	if reason == "" {
		attempt = 0
	}
	return changed(r.tx(ctx).Exec(`UPDATE alarm_work SET due_at=?,lease_until=NULL,last_reason=?,updated_at=?,
	attempt=?,cursor_id=? WHERE tenant_id=? AND id=? AND generation=? AND lease_until>?`,
		stamp(next), reason, at, attempt, optional(w.Cursor), tenantID(ctx), w.ID, w.Generation, at))
}

// ReviewGap 待核实结论仍为 BUFFERED，不把人工接管误报为已执行。
func (r *Repository) ReviewGap(ctx context.Context, cursorID string, hold bool) error {
	tid, now := tenantID(ctx), r.now()
	if err := changed(r.tx(ctx).Exec(`UPDATE alarm_cursor SET review_required=?,updated_at=?
	WHERE tenant_id=? AND id=?`, hold, now, tid, cursorID)); err != nil {
		return err
	}
	return r.tx(ctx).Exec(`UPDATE alarm_signal SET review_required=?,updated_at=? WHERE tenant_id=?
	AND cursor_id=? AND outcome=2`, hold, now, tid, cursorID).Error
}

// ScheduleReview 操作员只能唤醒原有隔离记录，禁止任意指向另一策略的游标。
func (r *Repository) ScheduleReview(ctx context.Context, policyID, recordID string, at time.Time) error {
	var cursor string
	var revision int64
	// 审计记录指向游标，信号行和原动作指向同一游标。三种引用都必须仍属于待核验的原策略。
	err := r.tx(ctx).Raw(`SELECT c.id,c.policy_revision FROM alarm_cursor c
	JOIN alarm_key k ON k.tenant_id=c.tenant_id AND k.id=c.key_id
	WHERE c.tenant_id=? AND k.policy_id=? AND c.review_required AND
	(c.id=? OR EXISTS (SELECT 1 FROM alarm_signal s WHERE s.tenant_id=c.tenant_id
	AND s.cursor_id=c.id AND s.policy_id=k.policy_id AND s.outcome=2 AND s.review_required
	AND (s.id=? OR s.action_id=?))) FOR UPDATE OF c`,
		tenantID(ctx), policyID, recordID, recordID, recordID).Row().Scan(&cursor, &revision)
	if err != nil {
		return missing(err)
	}
	if err := r.ReviewGap(ctx, cursor, false); err != nil {
		return err
	}
	return r.Enqueue(ctx, biz.Gap, cursor, revision, at)
}

// WakeCandidates 根据父实例或静默变更按页唤醒受影响候选，只改变处理时刻，不替代最终判定。
func (r *Repository) WakeCandidates(ctx context.Context, id, cursor string, at time.Time) (string, error) {
	tid := tenantID(ctx)
	q := r.tx(ctx).Table("alarm_candidate c").Select("c.id").
		Where("c.tenant_id=? AND c.recheck_at IS NOT NULL AND c.notification_id IS NULL", tid).
		Where(`(c.policy_id=? OR EXISTS (SELECT 1 FROM alarm_inhibition i
			WHERE i.tenant_id=c.tenant_id AND i.policy_id=c.policy_id AND i.revision=c.opening_revision
			AND i.parent_policy_id=?))`, id, id)
	if cursor != "" {
		q = q.Where("c.id>?", cursor)
	}
	var ids []string
	if err := q.Order("c.id").Limit(500).Scan(&ids).Error; err != nil {
		return "", err
	}
	if len(ids) == 0 {
		return "", nil
	}
	if err := r.tx(ctx).Exec(`UPDATE alarm_work SET due_at=?,updated_at=? WHERE tenant_id=? AND kind=?
	AND target_id IN ? AND due_at IS NOT NULL`, at, at, tid, biz.Dispatch, ids).Error; err != nil {
		return "", err
	}
	if len(ids) < 500 {
		return "", nil
	}
	return ids[len(ids)-1], nil
}

// MarkReview 只停止自动化，保持未恢复的原始状态供人工核实。
func (r *Repository) MarkReview(ctx context.Context, ids []string, reason string) error {
	if len(ids) == 0 {
		return nil
	}
	tid, at := tenantID(ctx), r.now()
	if err := r.tx(ctx).Exec(`UPDATE alarm_instance SET review_required=true,updated_at=? WHERE tenant_id=?
	AND id IN ? AND state BETWEEN 1 AND 3`, at, tid, ids).Error; err != nil {
		return err
	}
	if err := r.cancelPending(ctx, "id IN ?", ids, at); err != nil {
		return err
	}
	return r.RecordAudit(ctx, biz.Audit{
		Command: biz.Command{TenantID: tid, Actor: system, Entity: "alarm", Action: "blocked", ID: ids[0]},
		Reason:  reason, Count: int64(len(ids)),
	})
}

func (r *Repository) cancelPending(ctx context.Context, predicate string, value any, at time.Time) error {
	tid := tenantID(ctx)
	return r.tx(ctx).Exec(`WITH canceled AS (
	UPDATE alarm_timer SET state='CANCEL',next_check_at=?,updated_at=? WHERE tenant_id=? AND kind='escalation'
	AND state IN ('REGISTER','REGISTERED','VERIFY') AND timer_key IN (SELECT id FROM alarm_instance
		WHERE tenant_id=? AND `+predicate+`) RETURNING id)
	UPDATE alarm_work w SET generation=generation+1,lease_until=NULL,due_at=?,updated_at=?
	FROM canceled WHERE tenant_id=? AND w.kind='timer' AND w.target_id=canceled.id`,
		at, at, tid, tid, value, at, at, tid).Error
}

// ObservePending 按受控种类刷新最老逾期，已排空队列使用零值。
func (r *Repository) ObservePending(ctx context.Context) error {
	now := r.now()
	type age struct {
		Kind string
		Due  time.Time
	}
	var rows []age
	err := r.scan(ctx, "pending", &rows, `SELECT kind,min(
            CASE WHEN kind IN ('release','handoff','gap','bucket') THEN created_at ELSE due_at END
        ) AS due FROM alarm_work WHERE due_at IS NOT NULL
        AND (due_at<=? OR kind IN ('release','handoff','gap','bucket')) GROUP BY kind`, now)
	if err != nil {
		return err
	}
	ages := map[string]time.Duration{}
	for _, row := range rows {
		kind := row.Kind
		switch kind {
		case biz.CheckActive:
			kind = biz.Recheck
		case biz.Dispatch:
			kind = biz.SealBucket
		case biz.RepairTask:
			kind = biz.TrackReceipt
		}
		ages[kind] = max(ages[kind], now.Sub(row.Due))
	}
	for _, kind := range []string{
		biz.Sync, biz.HandoffSync, biz.Gap, biz.TimerWork,
		biz.SealBucket, biz.TrackReceipt, biz.Recheck,
	} {
		r.Metrics.Pending(kind, ages[kind])
	}
	return nil
}
