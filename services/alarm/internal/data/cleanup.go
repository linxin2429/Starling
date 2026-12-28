package data

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Retention 由服务入口传入已校验的保留时长。
type Retention struct{ Records, Signals, Schedule, Changes time.Duration }

type cleanupRule struct {
	table, predicate string
	cutoff           time.Time
}

func cleanupRules(now time.Time, retention Retention) []cleanupRule {
	month := now.Add(-30 * 24 * time.Hour)
	return []cleanupRule{
		{"alarm_request", "s.expires_at<=?", now},
		{"alarm_work", "s.due_at IS NULL AND s.updated_at<?", now.Add(-7 * 24 * time.Hour)},
		{"alarm_usage", "s.kind LIKE 'exports-%' AND s.updated_at<?", month},
		{"alarm_export_row", `s.updated_at<? AND NOT EXISTS(SELECT 1 FROM alarm_task t
   WHERE t.tenant_id=s.tenant_id AND t.id=s.task_id AND t.state IN ('queued','running'))`, now},
		{
			"alarm_signal", `s.outcome<>2 AND NOT s.review_required AND s.updated_at<?
   AND NOT EXISTS(SELECT 1 FROM alarm_instance i WHERE i.tenant_id=s.tenant_id
   AND i.origin_action_id=s.action_id AND i.state BETWEEN 1 AND 3)
   AND NOT EXISTS(SELECT 1 FROM alarm_candidate c WHERE c.tenant_id=s.tenant_id AND c.origin_action_id=s.action_id)`,
			now.Add(-retention.Signals),
		},
		{"alarm_timer", `s.state IN ('FIRED','CANCELED') AND s.updated_at<? AND NOT EXISTS(
   SELECT 1 FROM alarm_work w WHERE w.tenant_id=s.tenant_id AND w.target_id=s.id AND w.due_at IS NOT NULL)`, month},
		{"alarm_replay", `s.state IN ('DONE','EXPIRED','RESOLVED') AND s.updated_at<?`, month},
		{"alarm_bucket", `s.done AND s.updated_at<?
   AND NOT EXISTS(SELECT 1 FROM alarm_candidate c WHERE c.tenant_id=s.tenant_id AND c.bucket_id=s.id)
   AND NOT EXISTS(SELECT 1 FROM alarm_timer t WHERE t.tenant_id=s.tenant_id AND
   t.kind='storm' AND t.timer_key=s.id)`, month},
		{"alarm_candidate", `s.notification_id IS NULL AND s.updated_at<? AND s.recheck_at IS NULL AND
   NOT EXISTS(SELECT 1 FROM alarm_work w WHERE w.tenant_id=s.tenant_id AND w.target_id=s.id AND w.due_at IS NOT NULL)
   AND NOT EXISTS(SELECT 1 FROM alarm_bucket b WHERE b.tenant_id=s.tenant_id AND
   b.id=s.bucket_id AND NOT b.done)`, month},
		{"alarm_schedule", `s.effective_at<? AND EXISTS(SELECT 1 FROM alarm_schedule n
   WHERE n.tenant_id=s.tenant_id AND n.resource_id=s.resource_id AND n.revision>s.revision
   AND n.effective_at<=?)`, now.Add(-retention.Schedule)},
	}
}

// Reclaim 一次事务只清一批。以行锁和完整业务依据保护未决事实。
func (r *Repository) Reclaim(ctx context.Context, tenant string, retention Retention) (int64, error) {
	var total int64
	now := r.now()
	for _, rule := range cleanupRules(now, retention) {
		err := r.InTx(ctx, tenant, func(ctx context.Context) error {
			args := []any{tenant, rule.cutoff}
			if rule.table == "alarm_schedule" {
				args = append(args, rule.cutoff)
			}
			args = append(args, tenant)
			// 表名与谓词均来自上面的固定清单。
			q := `WITH batch AS (SELECT s.id FROM ` + rule.table + ` s WHERE s.tenant_id=? AND ` + rule.predicate +
				" ORDER BY s.id LIMIT 1000 FOR UPDATE OF s SKIP LOCKED) DELETE FROM " + rule.table +
				" d USING batch WHERE d.tenant_id=? AND d.id=batch.id"
			result := r.tx(ctx).Exec(q, args...)
			total += result.RowsAffected
			return result.Error
		})
		if err != nil {
			return total, err
		}
	}
	err := r.InTx(ctx, tenant, func(ctx context.Context) error {
		n, err := r.retireChanges(ctx, now.Add(-retention.Changes))
		if err != nil {
			return err
		}
		total += n
		n, err = r.retireClosed(ctx, now.Add(-retention.Records))
		if err != nil {
			return err
		}
		total += n
		n, err = r.retireNotifications(ctx, now.Add(-30*24*time.Hour))
		if err != nil {
			return err
		}
		total += n
		if total == 0 {
			return nil
		}
		return r.RecordAudit(ctx, biz.Audit{
			Command: biz.Command{
				TenantID: tenant, Actor: system, Entity: "retention",
				Action: "cleaned", ID: r.id(),
			}, Count: total,
		})
	})
	return total, err
}

func (r *Repository) retireChanges(ctx context.Context, cutoff time.Time) (int64, error) {
	tid := tenantID(ctx)
	var first int64
	row := r.tx(ctx).Raw(`SELECT earliest_seq FROM alarm_change_counter WHERE tenant_id=? FOR UPDATE`, tid).Scan(&first)
	if row.Error != nil || row.RowsAffected == 0 {
		return 0, row.Error
	}
	items, err := collect(r.tx(ctx).Raw(`SELECT alarm_change_seq,created_at FROM alarm_instance_change
 WHERE tenant_id=? AND alarm_change_seq>=? ORDER BY alarm_change_seq LIMIT 1000`, tid, first), scanChangeIndex)
	if err != nil {
		return 0, err
	}
	next := first
	for _, item := range items {
		if item.seq != next {
			return 0, biz.ErrHistory
		}
		if !item.at.Before(cutoff) {
			break
		}
		next++
	}
	if next == first {
		return 0, nil
	}
	res := r.tx(ctx).Exec(`DELETE FROM alarm_instance_change
 WHERE tenant_id=? AND alarm_change_seq>=? AND alarm_change_seq<?`, tid, first, next)
	if res.Error != nil {
		return 0, res.Error
	}
	if res.RowsAffected != next-first {
		return 0, biz.ErrHistory
	}
	return next - first, changed(r.tx(ctx).Exec(`UPDATE alarm_change_counter SET earliest_seq=?,updated_at=?
 WHERE tenant_id=? AND earliest_seq=?`, next, r.now(), tid, first))
}

type changeIndex struct {
	seq int64
	at  time.Time
}

func scanChangeIndex(s scanner) (changeIndex, error) {
	var v changeIndex
	err := s.Scan(&v.seq, &v.at)
	return v, err
}

func (r *Repository) retireClosed(ctx context.Context, cutoff time.Time) (int64, error) {
	tid := tenantID(ctx)
	result := r.tx(ctx).Exec(`WITH batch AS (
 SELECT s.id FROM alarm_instance s WHERE s.tenant_id=? AND s.state=5 AND s.closed_at<?
 AND NOT s.review_required AND NOT EXISTS(SELECT 1 FROM alarm_key k
 WHERE k.tenant_id=s.tenant_id AND k.active_alarm_id=s.id)
 AND NOT EXISTS(SELECT 1 FROM alarm_candidate c WHERE c.tenant_id=s.tenant_id AND c.alarm_id=s.id)
 AND NOT EXISTS(SELECT 1 FROM alarm_timer t WHERE t.tenant_id=s.tenant_id AND t.timer_key=s.id)
 ORDER BY s.id LIMIT 500 FOR UPDATE SKIP LOCKED),
 removed AS (DELETE FROM alarm_occurrence o USING batch WHERE o.tenant_id=? AND
 o.alarm_id=batch.id RETURNING o.alarm_id)
 DELETE FROM alarm_instance i USING removed WHERE i.tenant_id=? AND i.id=removed.alarm_id`, tid, cutoff, tid, tid)
	return result.RowsAffected, result.Error
}

// 每组及其通知一起回收，跨批不能出现部分可见的汇总成员。
func (r *Repository) retireNotifications(ctx context.Context, cutoff time.Time) (int64, error) {
	tid := tenantID(ctx)
	result := r.tx(ctx).Exec(`WITH locked AS MATERIALIZED (
 SELECT n.id,n.updated_at,(SELECT count(1) FROM alarm_candidate c
 WHERE c.tenant_id=n.tenant_id AND c.notification_id=n.id) AS members
 FROM alarm_notification n WHERE n.tenant_id=? AND n.updated_at<?
 AND n.next_check_at IS NULL AND n.receipt_pending=0 AND n.result_revision>0
 AND NOT EXISTS(SELECT 1 FROM alarm_replay x WHERE x.tenant_id=n.tenant_id AND x.reference_id=n.id)
 ORDER BY n.updated_at,n.id LIMIT 100 FOR UPDATE OF n SKIP LOCKED),
 counts AS (SELECT id,sum(members) OVER (ORDER BY updated_at,id) AS total
 FROM locked WHERE members BETWEEN 1 AND 1000),
 batch AS (SELECT id FROM counts WHERE total<=1000),
 removed AS (DELETE FROM alarm_candidate c USING batch WHERE c.tenant_id=? AND c.notification_id=batch.id)
 DELETE FROM alarm_notification n USING batch WHERE n.tenant_id=? AND n.id=batch.id`, tid, cutoff, tid, tid)
	return result.RowsAffected, result.Error
}

// ObservePartitions 只读系统目录，业务进程不需要迁移身份。
func (r *Repository) ObservePartitions(ctx context.Context) error {
	now := r.now()
	base := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	names := make([]string, 3)
	for i := range names {
		names[i] = db.PartitionName("alarm_record", base.AddDate(0, i+1, 0))
	}
	var rows []string
	err := r.scan(ctx, "partitions", &rows, `SELECT c.relname FROM pg_inherits i JOIN pg_class c ON i.inhrelid=c.oid
  WHERE i.inhparent='alarm_record'::regclass AND NOT i.inhdetachpending AND c.relname IN ? ORDER BY c.relname`, names)
	if err != nil {
		return err
	}
	n := 0
	for _, row := range rows {
		if row != names[n] {
			break
		}
		n++
	}
	r.Metrics.FuturePartitions(n)
	return nil
}
