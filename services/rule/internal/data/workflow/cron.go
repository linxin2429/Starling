package workflow

import (
	"context"
	"encoding/json/v2"
	"time"
	"uuid"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (s *Store) scheduleCron(tx *gorm.DB, b wf.Binding, at time.Time, enabled bool) error {
	raw, err := encode(wf.ScheduleSpec{
		RuleID: b.RuleID, BindingID: b.BindingID, VersionID: b.VersionID,
		ProductID: b.ProductID, BindingRevision: b.BindingRevision, ScopeRevision: b.ScopeRevision,
		ModelVersion: b.ModelVersion,
		Grant:        b.Grant, Members: b.Members, Trigger: b.Definition.Trigger,
	})
	if err != nil {
		return err
	}
	now := s.now()
	var key struct {
		ID       string
		Revision int64
	}
	err = one(tx.Raw(`INSERT INTO rule_cron(id,tenant_id,binding_id,revision,next_attempt_at,created_at,updated_at)
        VALUES (?,?,?,1,?,?,?) ON CONFLICT (tenant_id,binding_id) DO UPDATE
        SET revision=rule_cron.revision+1,next_attempt_at=LEAST(rule_cron.next_attempt_at,excluded.next_attempt_at),
            updated_at=excluded.updated_at RETURNING id,revision`, s.id(), b.TenantID, b.BindingID, at, now,
		now).Scan(&key))
	if err != nil {
		return err
	}
	if key.Revision > 1 {
		err = one(tx.Exec(`UPDATE rule_cron_spec SET end_at=?,updated_at=? WHERE tenant_id=? AND cron_id=?
            AND revision=? AND start_at<=? AND end_at IS NULL`, at, now, b.TenantID, key.ID, key.Revision-1, at))
		if err != nil {
			return err
		}
	}
	id := s.id()
	return one(tx.Exec(`INSERT INTO rule_cron_spec(id,tenant_id,cron_id,revision,request_id,enabled,start_at,spec,
        payload,
        created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)`, id, b.TenantID, key.ID, key.Revision,
		uuid.NewV4().String(), enabled, at, raw, []byte(id), now, now))
}

type cronRow struct {
	ID, TenantID, RequestID   string
	Revision, Sequence, Lease int64
	Enabled, Installed        bool
	StartAt, EndAt            time.Time
	Spec, Payload             []byte
}

func (r cronRow) cron() (wf.Cron, error) {
	c := wf.Cron{
		ID: r.ID, TenantID: r.TenantID, RequestID: r.RequestID, Revision: r.Revision, Sequence: r.Sequence,
		Lease: r.Lease, Enabled: r.Enabled, Installed: r.Installed, Start: r.StartAt, Payload: r.Payload,
	}
	if err := json.Unmarshal(r.Spec, &c.ScheduleSpec); err != nil {
		return c, corrupt()
	}
	return c, nil
}

// ClaimCron 仅领取当前生效的修订，提前写入的新计划不能中断旧定义。
func (s *Store) ClaimCron(ctx context.Context, tenant string) (wf.Cron, bool, error) {
	var row cronRow
	now := s.now()
	err := s.claimTransaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		row = cronRow{}
		err := tx.Raw(`SELECT c.id,c.tenant_id,c.sequence_no AS sequence,c.lease+1 AS lease,
            j.revision,j.request_id,j.enabled,j.installed,j.start_at,j.end_at,j.spec,j.payload
            FROM rule_cron c JOIN rule_cron_spec j ON j.tenant_id=c.tenant_id AND j.cron_id=c.id
            WHERE c.tenant_id=? AND c.next_attempt_at<=? AND NOT c.blocked AND (c.lease_until IS NULL OR
        c.lease_until<=?)
                AND j.start_at<=? AND (j.end_at IS NULL OR j.end_at>?)
            ORDER BY c.next_attempt_at,c.id LIMIT 1 FOR UPDATE OF c SKIP LOCKED`,
			tenant, now, now, now, now).Scan(&row).Error
		if err != nil || row.ID == "" {
			return err
		}
		return one(tx.Exec("UPDATE rule_cron SET lease=?,lease_until=?,updated_at=? WHERE tenant_id=? AND id=?",
			row.Lease, now.Add(leaseDuration), now, tenant, row.ID))
	})
	if err != nil || row.ID == "" {
		return wf.Cron{}, false, err
	}
	c, err := row.cron()
	return c, true, err
}

// Installed 保存本次登记结果，同步唤醒首次流水追赶。
func (s *Store) Installed(ctx context.Context, c wf.Cron, _ time.Time) error {
	at := s.now()
	return s.transaction(ctx, c.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := one(tx.Exec(`UPDATE rule_cron SET lease_until=NULL,next_attempt_at=?,updated_at=?
            WHERE tenant_id=? AND id=? AND lease=? AND lease_until>?`, at, at, c.TenantID, c.ID, c.Lease, at))
		if err != nil {
			return err
		}
		return one(tx.Exec(`UPDATE rule_cron_spec SET installed=true,updated_at=?
            WHERE tenant_id=? AND cron_id=? AND revision=? AND request_id=?`, at, c.TenantID, c.ID, c.Revision,
			c.RequestID))
	})
}

// RecordOccurrences 原子提交发生清单与权威连续序号，已缺失的历史需要人工核查。
func (s *Store) RecordOccurrences(ctx context.Context, c wf.Cron, page wf.CronPage) error {
	now := s.now()
	return s.transaction(ctx, c.TenantID, func(_ context.Context, tx *gorm.DB) error {
		if page.Missing {
			return one(tx.Exec(`UPDATE rule_cron SET blocked=true,next_attempt_at=NULL,lease_until=NULL,updated_at=?
                WHERE tenant_id=? AND id=? AND lease=? AND lease_until>?`, now, c.TenantID, c.ID, c.Lease, now))
		}
		seq := c.Sequence
		for _, p := range page.Events {
			if err := s.recordOccurrence(tx, c, p, now); err != nil {
				return err
			}
			seq = p.Sequence
		}
		next := now.Add(time.Minute)
		if !page.Next.IsZero() && page.Next.After(now) && page.Next.Before(next) {
			next = page.Next
		}
		if seq < page.Through {
			next = now
		}
		return one(tx.Exec(`UPDATE rule_cron SET sequence_no=?,lease_until=NULL,
                next_attempt_at=LEAST(?,(SELECT end_at FROM rule_cron_spec WHERE tenant_id=? AND cron_id=? AND
        revision=?)),
                updated_at=? WHERE tenant_id=? AND id=? AND lease=? AND lease_until>? AND sequence_no=?`,
			seq, next, c.TenantID, c.ID, c.Revision, now, c.TenantID, c.ID, c.Lease, now, c.Sequence))
	})
}

func specAt(tx *gorm.DB, c wf.Cron, p wf.CronEvent) (cronRow, error) {
	var row cronRow
	err := one(tx.Raw(`SELECT spec,payload,start_at,end_at,enabled FROM rule_cron_spec
        WHERE tenant_id=? AND cron_id=? AND revision=?`, c.TenantID, c.ID, p.Revision).Scan(&row))
	if err != nil {
		return row, err
	}
	if p.Reason != "" {
		return row, nil
	}
	var hint struct {
		CronRevision  int64
		FireID        string
		FireAt        time.Time
		PayloadDigest []byte
	}
	err = tx.Raw(`SELECT cron_revision,fire_id,fire_at,payload_digest FROM rule_cron_hint WHERE tenant_id=? AND
        cron_id=?
        AND sequence_no=? FOR UPDATE`, c.TenantID, c.ID, p.Sequence).Scan(&hint).Error
	if err != nil || hint.FireID == "" {
		return row, err
	}
	if hint.CronRevision != p.Revision || hint.FireID != p.ID || !hint.FireAt.Equal(p.FireAt) ||
		!validDigest(row.Payload, hint.PayloadDigest) {
		return row, corrupt()
	}
	return row, tx.Exec(`UPDATE rule_cron_hint SET status='VERIFIED' WHERE tenant_id=? AND cron_id=? AND sequence_no=?`,
		c.TenantID, c.ID, p.Sequence).Error
}
