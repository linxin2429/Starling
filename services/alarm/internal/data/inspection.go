package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// TenantPage 在最小平台权限下仅扫描租户标识。
func (r *Repository) TenantPage(ctx context.Context, after string) ([]string, error) {
	if after == "" {
		after = zeroID
	}
	return r.tenants(ctx, "tenants", `SELECT tenant_id FROM (
 SELECT tenant_id FROM alarm_usage WHERE tenant_id>?
 UNION SELECT tenant_id FROM alarm_template WHERE tenant_id>?
 UNION SELECT tenant_id FROM alarm_on_call_group WHERE tenant_id>?
 UNION SELECT tenant_id FROM alarm_request WHERE tenant_id>?
 UNION SELECT tenant_id FROM alarm_work WHERE tenant_id>?
 ) t WHERE tenant_id<>? ORDER BY tenant_id LIMIT 100`,
		after, after, after, after, after, audit.PlatformTenantID)
}

const zeroID = "00000000-0000-0000-0000-000000000000"

// EnqueueInspection 仅接受平台租户。系统定时器与漏日补录共享同一幂等记录。
func (r *Repository) EnqueueInspection(ctx context.Context, day int64) error {
	if tenantID(ctx) != audit.PlatformTenantID {
		return biz.ErrDenied
	}
	return r.newInspection(ctx, day)
}

func (r *Repository) newInspection(ctx context.Context, day int64) error {
	tid, now, id := tenantID(ctx), r.now(), r.id()
	result := r.tx(ctx).Exec(`INSERT INTO alarm_inspection
 (id,tenant_id,run_day,scanned,violations,reason,gap_from,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,0,0,'PENDING',(SELECT max(run_day) FROM alarm_inspection
 WHERE tenant_id=? AND run_day<? AND reason='DONE'),?,?,?,?)
 ON CONFLICT (tenant_id,run_day) DO NOTHING`, id, tid, day, tid, day, now, now, system, system)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	return r.inspectionAudit(ctx, id, "started", day, 0, 0)
}

func (r *Repository) inspectionAudit(ctx context.Context, id, action string, day, scanned, violations int64) error {
	reason := "CLEAN"
	if violations > 0 {
		reason = "ORPHAN"
	}
	if action == "failed" {
		reason = "CHECK_FAILED"
	}
	return r.RecordAudit(ctx, biz.Audit{
		Command:  biz.Command{TenantID: tenantID(ctx), Actor: system, ID: id, Entity: "inspection", Action: action},
		Revision: day, Count: scanned, Reason: reason,
	})
}

func plannedDay(now time.Time) int64 {
	t := now.UTC().Add(-2*time.Hour - 5*time.Minute)
	return int64(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

type inspectionState struct {
	id, cursor, reason                          string
	generation, day, pages, scanned, violations int64
	pos                                         int
}

const inspectCols = `id,coalesce(cursor_id::text,''),reason,generation,run_day,pages,scanned,violations,position_no`

func readInspection(row scanner) (inspectionState, error) {
	var s inspectionState
	err := row.Scan(&s.id, &s.cursor, &s.reason, &s.generation, &s.day, &s.pages, &s.scanned, &s.violations, &s.pos)
	return s, err
}

func (r *Repository) claimInspection(ctx context.Context) (inspectionState, error) {
	now, tid := r.now(), tenantID(ctx)
	day := plannedDay(now)
	if err := r.EnqueueInspection(ctx, day); err != nil {
		return inspectionState{}, err
	}
	// 仅合并尚未开始的过期巡检，不重置已经提交进度的工作。
	if err := r.tx(ctx).Exec(`UPDATE alarm_inspection SET reason='MERGED',updated_at=?
 WHERE tenant_id=? AND run_day<? AND reason='PENDING' AND generation=0`, now, tid, day).Error; err != nil {
		return inspectionState{}, err
	}
	q := `SELECT ` + inspectCols + ` FROM alarm_inspection WHERE tenant_id=? AND run_day<=?
  AND reason='PENDING' AND (lease_until IS NULL OR lease_until<=?) ORDER BY run_day LIMIT 1 FOR UPDATE SKIP LOCKED`
	s, err := readInspection(r.tx(ctx).Raw(q, tid, day, now).Row())
	if errors.Is(err, sql.ErrNoRows) {
		return inspectionState{}, nil
	}
	if err != nil {
		return s, err
	}
	s.generation++
	return s, changed(r.tx(ctx).Exec(`UPDATE alarm_inspection SET generation=?,lease_until=?,updated_at=?
  WHERE tenant_id=? AND id=?`, s.generation, now.Add(30*time.Second), now, tid, s.id))
}

func (r *Repository) saveInspection(ctx context.Context, s inspectionState) error {
	now := r.now()
	result := r.tx(ctx).Exec(`UPDATE alarm_inspection SET position_no=?,cursor_id=?,pages=?,scanned=?,violations=?,
 reason=?,lease_until=NULL,updated_at=? WHERE tenant_id=? AND id=? AND generation=? AND
 (lease_until IS NULL OR lease_until>?)`, s.pos, optional(s.cursor), s.pages, s.scanned, s.violations, s.reason,
		now, tenantID(ctx), s.id, s.generation, now)
	if err := changed(result); err != nil {
		return err
	}
	if s.reason == "DONE" {
		return r.inspectionAudit(ctx, s.id, "finished", s.day, s.scanned, s.violations)
	}
	return nil
}

// Inspect 在平台事务续租，在租户事务逐页检查。返回值指示是否还有未完成的页。
func (r *Repository) Inspect(ctx context.Context) (bool, error) {
	var job inspectionState
	err := r.InTx(ctx, audit.PlatformTenantID, func(ctx context.Context) error {
		var err error
		job, err = r.claimInspection(ctx)
		return err
	})
	if err != nil || job.id == "" {
		return false, err
	}
	err = r.inspectTenants(ctx, &job)
	saved := r.InTx(ctx, audit.PlatformTenantID, func(ctx context.Context) error {
		if err != nil {
			if e := r.inspectionAudit(ctx, job.id, "failed", job.day, job.scanned, job.violations); e != nil {
				return e
			}
		}
		return r.saveInspection(ctx, job)
	})
	return job.reason != "DONE", errors.Join(err, saved)
}

func (r *Repository) inspectTenants(ctx context.Context, job *inspectionState) error {
	tenants, err := r.TenantPage(ctx, job.cursor)
	if err != nil {
		return err
	}
	if len(tenants) == 0 {
		job.reason = "DONE"
		return nil
	}
	start := r.now()
	for _, tenant := range tenants {
		var local inspectionState
		for range 32 {
			if r.now().Sub(start) >= 10*time.Second {
				return nil
			}
			err := r.InTx(ctx, tenant, func(ctx context.Context) error {
				var err error
				local, err = r.inspectTenant(ctx, job.day)
				return err
			})
			if err != nil {
				return err
			}
			if local.reason == "DONE" {
				break
			}
		}
		if local.reason != "DONE" {
			return nil
		}
		job.cursor = tenant
		job.pages += local.pages
		job.scanned += local.scanned
		job.violations += local.violations
	}
	return nil
}

func (r *Repository) inspectTenant(ctx context.Context, day int64) (inspectionState, error) {
	if err := r.newInspection(ctx, day); err != nil {
		return inspectionState{}, err
	}
	s, err := readInspection(r.tx(ctx).Raw(`SELECT `+inspectCols+` FROM alarm_inspection
  WHERE tenant_id=? AND run_day=? FOR UPDATE`, tenantID(ctx), day).Row())
	if err != nil || s.reason == "DONE" {
		return s, err
	}
	links := inspectionLinks()
	if s.pos < 0 || s.pos >= len(links) {
		return s, biz.ErrHistory
	}
	if err := r.inspectPage(ctx, &s, links[s.pos]); err != nil {
		return s, err
	}
	if s.pos == len(links) {
		s.reason = "DONE"
	}
	return s, r.saveInspection(ctx, s)
}

type link struct{ source, alarm, valid string }

// 每一行谓词只比较同租户对象。失效授权、已结清并过期的历史动作不当作活跃引用。
func inspectionLinks() []link {
	return []link{
		{"alarm_key", "s.active_alarm_id", `EXISTS(SELECT 1 FROM alarm_policy p WHERE
		p.tenant_id=s.tenant_id AND p.id=s.policy_id)
 AND (s.active_alarm_id IS NULL OR EXISTS(SELECT 1 FROM alarm_instance i WHERE i.tenant_id=s.tenant_id
 AND i.id=s.active_alarm_id AND i.key_id=s.id AND i.state BETWEEN 1 AND 3))`},
		{"alarm_instance", "s.id", `EXISTS(SELECT 1 FROM alarm_key k WHERE k.tenant_id=s.tenant_id AND k.id=s.key_id
 AND (s.state>3 OR k.active_alarm_id=s.id))
 AND EXISTS(SELECT 1 FROM alarm_occurrence o WHERE o.tenant_id=s.tenant_id AND o.alarm_id=s.id)
 AND EXISTS(SELECT 1 FROM alarm_policy_revision p WHERE p.tenant_id=s.tenant_id
 AND p.resource_id=s.policy_id AND p.revision=s.opening_revision)
 AND (s.state>3 OR EXISTS(SELECT 1 FROM alarm_signal a WHERE a.tenant_id=s.tenant_id
 AND a.action_id=s.origin_action_id))`},
		{"alarm_cursor", "k.active_alarm_id", `EXISTS(SELECT 1 FROM alarm_policy_revision
		p WHERE p.tenant_id=s.tenant_id
 AND p.resource_id=k.policy_id AND p.revision=s.policy_revision)`},
		{"alarm_policy_revision", "NULL", `s.template_id IS NULL OR EXISTS(SELECT 1 FROM alarm_template_revision t
 WHERE t.tenant_id=s.tenant_id AND t.resource_id=s.template_id AND t.revision=s.template_revision)`},
		{"alarm_schedule", "NULL", `EXISTS(SELECT 1 FROM alarm_on_call_group g WHERE g.tenant_id=s.tenant_id
 AND g.id=s.resource_id)`},
		{"alarm_candidate", "s.alarm_id", `EXISTS(SELECT 1 FROM alarm_instance i WHERE
		i.tenant_id=s.tenant_id AND i.id=s.alarm_id)
 AND (s.bucket_id IS NULL OR EXISTS(SELECT 1 FROM alarm_bucket b WHERE b.tenant_id=s.tenant_id AND b.id=s.bucket_id))
 AND (s.notification_id IS NULL OR EXISTS(SELECT 1 FROM alarm_notification n
 WHERE n.tenant_id=s.tenant_id AND n.id=s.notification_id))`},
		{"alarm_timer", "CASE WHEN s.kind='escalation' THEN s.timer_key END", `(s.kind='storm' AND EXISTS(
 SELECT 1 FROM alarm_bucket b WHERE b.tenant_id=s.tenant_id AND b.id=s.timer_key))
 OR (s.kind='escalation' AND EXISTS(SELECT 1 FROM alarm_instance i WHERE
 i.tenant_id=s.tenant_id AND i.id=s.timer_key))`},
		{"alarm_notification", "NULL", `EXISTS(SELECT 1 FROM alarm_candidate c WHERE c.tenant_id=s.tenant_id
 AND c.notification_id=s.id)`},
		{"alarm_export_row", "NULL", `EXISTS(SELECT 1 FROM alarm_task t WHERE
		t.tenant_id=s.tenant_id AND t.id=s.task_id)`},
		{"alarm_export_spec", "NULL", `EXISTS(SELECT 1 FROM alarm_task t WHERE
		t.tenant_id=s.tenant_id AND t.id=s.task_id)`},
		{"alarm_replay", "NULL", `EXISTS(SELECT 1 FROM alarm_notification n WHERE
		n.tenant_id=s.tenant_id AND n.id=s.reference_id)`},
	}
}

func (r *Repository) inspectPage(ctx context.Context, s *inspectionState, l link) error {
	after := s.cursor
	if after == "" {
		after = zeroID
	}
	from := l.source + " s"
	if l.source == "alarm_cursor" {
		from += " LEFT JOIN alarm_key k ON k.tenant_id=s.tenant_id AND k.id=s.key_id"
	}
	q := "SELECT s.id,coalesce((" + l.alarm + ")::text,''),(" + l.valid + ") FROM " + from +
		" WHERE s.tenant_id=? AND s.id>? ORDER BY s.id LIMIT 500"
	type ref struct {
		id, alarm string
		ok        bool
	}
	rows, err := collect(r.tx(ctx).Raw(q, tenantID(ctx), after), func(row scanner) (ref, error) {
		var v ref
		err := row.Scan(&v.id, &v.alarm, &v.ok)
		return v, err
	})
	if err != nil {
		return err
	}
	var review []string
	for _, row := range rows {
		s.scanned++
		s.cursor = row.id
		if !row.ok {
			r.Metrics.Integrity(ctx, "orphan")
			s.violations++
			if row.alarm != "" {
				review = append(review, row.alarm)
			}
		}
	}
	if len(rows) < 500 {
		s.pos++
		s.cursor = ""
	}
	s.pages++
	return r.MarkReview(ctx, review, "ORPHAN")
}
