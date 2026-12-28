package workflow

import (
	"bytes"
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// ObserveTimer 先验证精确时刻和参数摘要。未知通知不得直接变成已完成的动作证据。
func (s *Store) ObserveTimer(ctx context.Context, p wf.TimerProof) error {
	return s.transaction(ctx, p.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		fresh, err := mark(ctx, tx, "rule-timer", p.MID)
		if err != nil || !fresh {
			return err
		}
		now := s.now()
		switch p.Kind {
		case "cron":
			return s.hint(tx, p, now)
		case "orphan_check":
			return s.inspectNotice(tx, p, now)
		default:
			return s.notice(tx, p, now)
		}
	})
}

func (s *Store) notice(tx *gorm.DB, p wf.TimerProof, at time.Time) error {
	var row struct {
		Kind, Status, FireID string
		Generation           int64
		PayloadDigest        []byte
		FireAt               time.Time
	}
	q := tx.Raw(`SELECT kind,status,fire_id,generation,payload_digest,fire_at FROM rule_wait
        WHERE tenant_id=? AND id=? FOR UPDATE`, p.TenantID, p.ID).Scan(&row)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected == 0 || row.Kind != p.Kind || row.Generation < p.Generation {
		return corrupt()
	}
	if row.Generation > p.Generation || completedWait(row.Status) {
		return nil
	}
	if !row.FireAt.Equal(p.FireAt) || !bytes.Equal(row.PayloadDigest, p.PayloadDigest[:]) {
		return corrupt()
	}
	if row.FireID != "" && row.FireID != p.FireID {
		return corrupt()
	}
	if row.Status == wf.Settle {
		return nil
	}
	op := wf.Lookup
	if row.FireID != "" {
		op = wf.Settle
	}
	err := one(tx.Exec(`UPDATE rule_wait SET notified_id=?,status=?,updated_at=? WHERE tenant_id=? AND id=?
        AND generation=?`, p.FireID, op, at, p.TenantID, p.ID, p.Generation))
	if err != nil {
		return err
	}
	if err := tx.Exec(`UPDATE rule_timer_intent SET next_attempt_at=NULL,lease_until=NULL,updated_at=?
        WHERE tenant_id=? AND wait_id=? AND generation=? AND operation NOT IN ('REGISTER','CANCEL')`,
		at, p.TenantID, p.ID, p.Generation).Error; err != nil {
		return err
	}
	return s.enqueueTimer(tx, p.TenantID, p.ID, p.Generation, op, at)
}

func (s *Store) inspectNotice(tx *gorm.DB, p wf.TimerProof, at time.Time) error {
	day := p.FireAt.UTC()
	version := day.Year()*10000 + int(day.Month())*100 + day.Day()
	if p.TenantID != audit.PlatformTenantID || !day.Equal(day.Truncate(24*time.Hour).Add(2*time.Hour)) ||
		p.Generation != int64(version) || p.ID != "orphan_check" {
		return corrupt()
	}
	return tx.Exec(`INSERT INTO rule_inspection(id,tenant_id,scheduled_date,created_at,updated_at)
        VALUES (?,?,?,?,?) ON CONFLICT (tenant_id,scheduled_date) DO NOTHING`, s.id(), p.TenantID,
		day.Format(time.DateOnly), at, at).Error
}

func (s *Store) hint(tx *gorm.DB, p wf.TimerProof, at time.Time) error {
	q := tx.Exec(`INSERT INTO rule_cron_hint(id,tenant_id,cron_id,sequence_no,cron_revision,fire_id,fire_at,
        payload_digest,status,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,'PENDING',?,?) ON CONFLICT (tenant_id,cron_id,sequence_no)
        DO UPDATE SET updated_at=excluded.updated_at WHERE rule_cron_hint.fire_id=excluded.fire_id AND
            rule_cron_hint.cron_revision=excluded.cron_revision AND rule_cron_hint.fire_at=excluded.fire_at AND
        rule_cron_hint.payload_digest=excluded.payload_digest`,
		s.id(), p.TenantID, p.ID, p.Generation, p.CronRevision, p.FireID, p.FireAt, p.PayloadDigest[:], at, at)
	if err := one(q); err != nil {
		return err
	}
	return tx.Exec(`UPDATE rule_cron SET next_attempt_at=LEAST(next_attempt_at,?),updated_at=?
        WHERE tenant_id=? AND id=? AND sequence_no<? AND NOT blocked`, at, at, p.TenantID, p.ID, p.Generation).Error
}

func completedWait(status string) bool {
	return status == wf.Canceled || status == wf.Settled || status == wf.Blocked
}
