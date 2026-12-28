package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

const inspectPage = 500

type inspection struct {
	ID, LastTenant uuid.UUID
	FinishedAt     time.Time
}

func latestPlanned(now time.Time) time.Time {
	day := now.UTC().Truncate(24 * time.Hour)
	if now.Before(day.Add(2*time.Hour + 15*time.Minute)) {
		day = day.Add(-24 * time.Hour)
	}
	return day
}

// OrphanCheck 只登记计划批次。定时消息交付不等待跨租户巡检完成。
func (s *Store) OrphanCheck(ctx context.Context, id uuid.UUID, at time.Time) error {
	_, err := s.daily(ctx, id, at.UTC().Truncate(24*time.Hour))
	return err
}

func (s *Store) daily(ctx context.Context, mid uuid.UUID, day time.Time) (inspection, error) {
	platform := uuid.MustParse(audit.PlatformTenantID)
	return read(ctx, s, platform, func(ctx context.Context, tx *gorm.DB) (inspection, error) {
		var check inspection
		if mid != uuid.Nil {
			first, err := inbox.MarkTx(ctx, tx, "notify-timer", mid)
			if err != nil || !first {
				return check, err
			}
		}
		now := s.now()
		err := tx.Exec(`INSERT INTO notify_check(id,tenant_id,planned_date,gap_days,checked_count,issue_count,
 created_at,updated_at,created_by,updated_by)
 SELECT ?,?,?,greatest(0,?::date-max(planned_date)-1),0,0,?,?,?,? FROM notify_check
 WHERE tenant_id=? AND planned_date<? ON CONFLICT(tenant_id,planned_date) DO NOTHING`,
			s.ids.New(), platform, day, day, now, now, system, system, platform, day).Error
		if err != nil {
			return check, err
		}
		err = one(tx.
			Raw("SELECT id,last_tenant,finished_at FROM notify_check WHERE tenant_id=? AND planned_date=?",
				platform, day), &check)
		return check, err
	})
}

// Reconcile 由持有租约的单个实例在启动和每小时调用。漏日合并，进度按租户提交，可安全恢复。
func (s *Store) Reconcile(ctx context.Context) error {
	if s.platform == nil {
		return db.ErrPlatformNotAllowed
	}
	// 当天的巡检进度可能先于结束审计落库。先补记上轮结果，避免因已完成而跳过重试。
	if err := errors.Join(s.scans.orphans.Flush(ctx), s.scans.metrics.Flush(ctx)); err != nil {
		return err
	}
	check, err := s.daily(ctx, uuid.Nil, latestPlanned(s.now()))
	if err != nil {
		return err
	}
	if check.FinishedAt.IsZero() {
		if err := s.scans.orphans.RunPages(ctx, func(ctx context.Context, page func(int64, error)) error {
			return s.inspect(ctx, &check, page)
		}); err != nil {
			return err
		}
	}
	return s.scans.metrics.RunPages(ctx, s.measure)
}

func (s *Store) inspect(ctx context.Context, check *inspection, page func(int64, error)) error {
	for {
		rows, err := s.candidates(ctx, check.LastTenant, false, inspectPage)
		page(int64(len(rows)), err)
		if err != nil {
			return err
		}
		for _, row := range rows {
			n, err := s.checkTenant(ctx, row.TenantID)
			if err != nil {
				return err
			}
			pending, err := s.pendingSince(ctx, row.TenantID)
			if err != nil {
				return err
			}
			if err := s.advance(ctx, check, row.TenantID, n, pending); err != nil {
				return err
			}
			check.LastTenant = row.TenantID
		}
		if len(rows) < inspectPage {
			return s.advance(ctx, check, uuid.Nil, 0, time.Time{})
		}
	}
}

func (s *Store) advance(ctx context.Context, check *inspection, next uuid.UUID, count int, pending time.Time) error {
	t := uuid.MustParse(audit.PlatformTenantID)
	return s.Tx(ctx, t, func(ctx context.Context) error {
		tx, err := s.tx(ctx, t)
		if err != nil {
			return err
		}
		now := s.now()
		if next != uuid.Nil {
			return changed(tx.Exec(`UPDATE notify_check SET last_tenant=?,checked_count=checked_count+1,
 issue_count=issue_count+?,oldest_pending=least(oldest_pending,?),updated_at=? WHERE tenant_id=? AND id=?
 AND last_tenant IS NOT DISTINCT FROM ? AND finished_at IS NULL`,
				next, count, nullable(pending), now, t, check.ID, nullable(check.LastTenant)))
		}
		if err := changed(tx.Exec(`UPDATE notify_check SET finished_at=?,updated_at=?
 WHERE tenant_id=? AND id=? AND last_tenant IS NOT DISTINCT FROM ? AND finished_at IS NULL`,
			now, now, t, check.ID, nullable(check.LastTenant))); err != nil {
			return err
		}
		who := audit.SystemActor("notify-reconcile")
		return s.auditor.Record(ctx, tx, audit.Entry{
			TenantID: t.String(), Entity: "orphan_check", Action: "completed", Actor: &who,
			ResourceType: "notify.iot/Check", ResourceName: "notificationChecks/" + check.ID.String(),
		})
	})
}

func (s *Store) checkTenant(ctx context.Context, t uuid.UUID) (int, error) {
	total := 0
	for {
		n, err := read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (int, error) {
			issues, err := s.anomalies(tx, t)
			if err != nil {
				return 0, err
			}
			for _, issue := range issues {
				if err := s.issue(ctx, tx, t, issue.ID, issue.Stage); err != nil {
					return 0, err
				}
			}
			return len(issues), nil
		})
		if err != nil {
			return 0, err
		}
		total += n
		if n < inspectPage {
			break
		}
	}
	if total > 0 {
		s.metrics.Integrity(ctx, "orphan")
	}
	if err := s.rotateDenials(ctx, t); err != nil {
		s.metrics.Integrity(ctx, "orphan")
		return total, err
	}
	return total, s.purgeExpired(ctx, t)
}

// SetMetrics 在启动前为巡检配置进程的统一指标注册表。
func (s *Store) SetMetrics(m *observe.Metrics) { s.metrics = m }

type anomaly struct {
	ID    uuid.UUID
	Stage string
}

// 仅隔离异常引用和已越界的未结状态。每页排除已登记项，重启可继续检查且不重复审计。
func (s *Store) anomalies(tx *gorm.DB, t uuid.UUID) ([]anomaly, error) {
	var rows []anomaly
	now := s.now()
	err := tx.Raw(`WITH args AS (SELECT ?::uuid AS tenant, ?::timestamptz AS earliest, ?::timestamptz AS cutoff),
 defects AS (
 SELECT b.id,'dependency' AS stage FROM notify_binding b,args
 WHERE b.tenant_id=args.tenant AND
 (SELECT count(*) FROM notify_revision r WHERE r.tenant_id=b.tenant_id
 AND r.id IN (b.channel_revision_id,b.template_revision_id,b.route_revision_id))<>3
 UNION ALL
 SELECT v.id,'proof' FROM notify_verification v,args WHERE v.tenant_id=args.tenant
 AND v.invalidated_at IS NULL AND v.contact_id IS NOT NULL AND NOT EXISTS
 (SELECT 1 FROM notify_resource h WHERE h.tenant_id=v.tenant_id AND h.id=v.contact_id
 AND h.deleted_at IS NULL)
 UNION ALL
 SELECT k.id,'target' FROM notify_target_key k,args WHERE k.tenant_id=args.tenant
 AND k.delivery_at>=args.earliest AND NOT EXISTS(SELECT 1 FROM notification_delivery d
 WHERE d.tenant_id=k.tenant_id AND d.id=k.delivery_id AND d.created_at=k.delivery_at
 AND d.notification_id=k.notification_id AND d.dispatch_id IS NOT DISTINCT FROM k.dispatch_id)
 UNION ALL
 SELECT k.id,'message' FROM inbox_identity k,args WHERE k.tenant_id=args.tenant
 AND k.inbox_at>=args.earliest AND NOT EXISTS(SELECT 1 FROM inbox_message m
 WHERE m.tenant_id=k.tenant_id AND m.id=k.inbox_id AND m.created_at=k.inbox_at AND m.user_id=k.user_id)
 UNION ALL
 SELECT n.id,'counts' FROM notification n,args WHERE n.tenant_id=args.tenant
 AND n.created_at>=args.earliest AND n.total_count<>(SELECT count(*) FROM notification_delivery d
 WHERE d.tenant_id=n.tenant_id AND d.notification_id=n.id AND d.created_at=n.created_at)
 UNION ALL
 SELECT a.id,'attempt' FROM notify_attempt a,args WHERE a.tenant_id=args.tenant
 AND a.created_at>=args.earliest AND a.state='SENDING' AND a.observe_until<args.cutoff
 ) SELECT d.id,d.stage FROM defects d,args WHERE NOT EXISTS(
 SELECT 1 FROM notify_issue i WHERE i.tenant_id=args.tenant AND i.stage=d.stage
 AND i.object_id=d.id AND i.resolved_at IS NULL) ORDER BY d.id,d.stage LIMIT ?`,
		t, now.Add(-retention), now, inspectPage).Scan(&rows).Error
	return rows, err
}

// pendingSince 仅在租户应用事务下读取未结引用，向巡检汇总写入最小时间，不暴露任一业务对象。
// 公告预约只依赖未分区的公告与审批修订，远期预约不应延长其他通知流水的保留期。
func (s *Store) pendingSince(ctx context.Context, t uuid.UUID) (time.Time, error) {
	return read(ctx, s, t, func(_ context.Context, tx *gorm.DB) (time.Time, error) {
		var found struct{ Earliest time.Time }
		err := one(tx.Raw(`SELECT min(created_at) AS earliest FROM (
 SELECT min(created_at) AS created_at FROM notification WHERE tenant_id=? AND (pending_count>0 OR receipt_pending>0)
 UNION ALL SELECT min(created_at) FROM notify_work WHERE tenant_id=? AND kind<>'activate' AND finished_at IS NULL
 UNION ALL SELECT min(created_at) FROM notify_dispatch WHERE tenant_id=? AND (state='' OR receipt_pending OR retryable)
 UNION ALL SELECT min(created_at) FROM notify_dispatch_work WHERE tenant_id=? AND state<>'CLOSED'
 UNION ALL SELECT min(created_at) FROM notify_attempt WHERE tenant_id=? AND
 (state='SENDING' OR material_cipher IS NOT NULL OR
 provider_ref_cipher IS NOT NULL)) unsettled`, t, t, t, t, t), &found)
		return found.Earliest, err
	})
}
