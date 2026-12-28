package workflow

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// ClaimArchive 首次确认只从已发布 outbox 获取。以租户为单位限制在途批次，不持锁等待远程核查。
func (s *Store) ClaimArchive(ctx context.Context, tenant string, first bool) ([]wf.ArchiveRecord, error) {
	now := s.now()
	var rows []wf.ArchiveRecord
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		if first {
			if err := capturePublished(tx, tenant, now, s.ArchiveBatch); err != nil {
				return err
			}
		}
		busy, err := s.archiveBusy(tx, tenant, now, first)
		if err != nil || busy {
			return err
		}
		head, err := s.archiveHead(tx, tenant, first, now)
		if err != nil || head.RuleID == "" {
			return err
		}
		day := head.RecordTime.UTC().Truncate(24 * time.Hour)
		return tx.Raw(`WITH batch AS (
            SELECT id FROM rule_archive_pending WHERE tenant_id=? AND rule_id=? AND record_time>=? AND record_time<?
                AND next_check_at<=? AND published_at IS NOT NULL AND (checks=0)=?
                AND (lease_until IS NULL OR lease_until<=?)
                AND (replay_lease_until IS NULL OR replay_lease_until<=?)
                AND status IN ('PENDING','MISSING','UNKNOWN') ORDER BY next_check_at,id LIMIT ? FOR UPDATE SKIP LOCKED
            ) UPDATE rule_archive_pending p SET lease=p.lease+1,lease_until=?,updated_at=? FROM batch
            WHERE p.tenant_id=? AND p.id=batch.id RETURNING p.tenant_id,p.rule_id,p.id,p.wire_digest AS digest,
                p.record_time AS record_at,p.published_at,p.replayed_at,p.lease,p.status AS previous,
                p.record_bytes,p.stream_epoch,p.stream_sequence,p.replay_sequence`,
			tenant, head.RuleID, day, day.Add(24*time.Hour), now, first, now, now, s.ArchiveBatch,
			now.Add(leaseDuration), now, tenant).Scan(&rows).Error
	})
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	granted, err := s.reserveCheck(ctx, first)
	if err != nil || !granted {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return nil, errors.Join(err, s.releaseChecks(release, rows))
	}
	return rows, nil
}

type archiveHead struct {
	RuleID     string
	RecordTime time.Time
}

func (s *Store) archiveHead(tx *gorm.DB, tenant string, first bool, now time.Time) (archiveHead, error) {
	var head archiveHead
	at := now
	if first {
		at = now.Add(-10 * time.Second)
	}
	err := tx.Raw(`SELECT rule_id,record_time FROM rule_archive_pending
        WHERE tenant_id=? AND next_check_at<=? AND published_at IS NOT NULL AND (checks=0)=?
            AND (lease_until IS NULL OR lease_until<=?) AND (replay_lease_until IS NULL OR replay_lease_until<=?)
            AND status IN ('PENDING','MISSING','UNKNOWN') ORDER BY next_check_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
		tenant, at, first, now, now).Scan(&head).Error
	if err != nil || head.RuleID != "" || !first {
		return head, err
	}
	// 只统计短暂合批窗口内的新记录。积压路径按到期时间取队首，不全表聚合。
	err = tx.Raw(`SELECT rule_id, min(record_time) AS record_time FROM rule_archive_pending
        WHERE tenant_id=? AND next_check_at>? AND next_check_at<=? AND published_at IS NOT NULL AND checks=0
            AND (lease_until IS NULL OR lease_until<=?) AND status='PENDING'
        GROUP BY rule_id,date_trunc('day',record_time,'UTC') HAVING count(*)>=?
        ORDER BY min(next_check_at),rule_id LIMIT 1`, tenant, at, now, now, s.ArchiveBatch).Scan(&head).Error
	return head, err
}

func capturePublished(tx *gorm.DB, tenant string, now time.Time, limit int) error {
	return tx.Exec(`WITH initial AS (
        SELECT p.id,m.published_at,m.rule_stream_epoch,m.rule_stream_sequence FROM rule_archive_pending p
        LEFT JOIN mq_outbox m ON m.tenant_id=p.tenant_id AND m.id=p.id AND m.subject=p.subject
            AND m.payload=p.payload AND convert_to(m.headers::text,'UTF8')=p.headers
        WHERE p.tenant_id=? AND p.next_check_at<=? AND p.published_at IS NULL AND p.status='PENDING'
        ORDER BY p.next_check_at,p.id LIMIT ? FOR UPDATE OF p SKIP LOCKED
        ) UPDATE rule_archive_pending p SET published_at=i.published_at,stream_epoch=i.rule_stream_epoch,
            stream_sequence=i.rule_stream_sequence,next_check_at=COALESCE(i.published_at+INTERVAL '60 seconds',?),
            updated_at=? FROM initial i WHERE p.tenant_id=? AND p.id=i.id`,
		tenant, now, limit, now.Add(10*time.Second), now, tenant).Error
}

func (s *Store) archiveBusy(tx *gorm.DB, tenant string, now time.Time, first bool) (bool, error) {
	err := tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,created_at,updated_at)
        VALUES (?,?,'ARCHIVE',0,?,?) ON CONFLICT (tenant_id,quota_type) DO NOTHING`, s.id(), tenant, now, now).Error
	if err != nil {
		return false, err
	}
	var lock struct{ ID string }
	if err = tx.Raw(`SELECT id FROM rule_quota WHERE tenant_id=? AND quota_type='ARCHIVE'
        FOR UPDATE SKIP LOCKED`, tenant).Scan(&lock).Error; err != nil || lock.ID == "" {
		return true, err
	}
	var busy int
	err = tx.Raw("SELECT 1 FROM rule_archive_pending WHERE tenant_id=? AND lease_until>? LIMIT 1", tenant,
		now).Scan(&busy).Error
	if err != nil || busy != 0 {
		return true, err
	}
	// 两个核对队列共享租户在途槽，持久记录上一轮，避免多个副本固定偏向同一类。
	return false, one(tx.Exec(`UPDATE rule_quota SET used=CASE WHEN ? THEN 1 ELSE 0 END,
        updated_at=? WHERE tenant_id=? AND quota_type='ARCHIVE'`, first, now, tenant))
}

// ApplyChecks 对整批原始租约与摘要进行 CAS，空响应或无效 ID 由上层合并为整批 UNKNOWN。
func (s *Store) ApplyChecks(ctx context.Context, rows []wf.ArchiveRecord, status []string, allowReplay bool) error {
	if len(rows) == 0 || len(rows) != len(status) {
		return corrupt()
	}
	tenant := rows[0].TenantID
	at := s.now()
	return s.transaction(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		var bytes, records int64
		for i := range rows {
			r := rows[i]
			if r.TenantID != tenant || r.RecordBytes <= 0 {
				return corrupt()
			}
			if status[i] == wf.Match {
				bytes += r.RecordBytes
				records++
			}
			if err := s.check(ctx, tx, r, status[i], allowReplay, at); err != nil {
				return err
			}
		}
		if records > 0 {
			return s.adjustArchive(tx, tenant, -bytes, -records, at)
		}
		return nil
	})
}

func (s *Store) check(
	ctx context.Context, tx *gorm.DB, r wf.ArchiveRecord, status string, allow bool, at time.Time,
) error {
	var policy int64
	if allow && s.approveReplay(r, status, at) {
		policy = s.ReplayPolicy
	}
	matched := status == wf.Match
	var next any = at.Add(time.Minute)
	expired := !at.Before(r.RecordAt.Add(30 * 24 * time.Hour))
	if expired {
		next = at.Add(24 * time.Hour)
	}
	if matched || status == wf.DigestConflict {
		next = nil
	}
	var row struct {
		ExecutionID string
		ReplayNo    int64
	}
	err := one(tx.Raw(`UPDATE rule_archive_pending SET lease_until=NULL,status=?,next_check_at=?,checked_at=?,
        checks=checks+1,updated_at=?,replay_approval=?,payload=CASE WHEN ? THEN NULL ELSE payload END,
        headers=CASE WHEN ? THEN NULL ELSE headers END,record_bytes=CASE WHEN ? THEN 0 ELSE record_bytes END
        WHERE tenant_id=? AND rule_id=? AND id=? AND record_time=? AND wire_digest=? AND lease=? AND lease_until>?
          AND status=? AND record_bytes=? RETURNING execution_id,replay_no`,
		status, next, at, at, policy, matched, matched, matched,
		r.TenantID, r.RuleID, r.ID, r.RecordAt, r.Digest, r.Lease, at, r.Previous, r.RecordBytes).Scan(&row))
	if err != nil {
		return err
	}
	switch {
	case matched:
		return settleArchive(tx, r, at)
	case status == wf.DigestConflict || expired:
		if err := cancelReplay(tx, r, at); err != nil {
			return err
		}
		return s.gap(ctx, tx, r, status, row.ExecutionID, at)
	case policy > 0:
		return s.planReplay(ctx, tx, r, row.ExecutionID, row.ReplayNo+1, at)
	default:
		return nil
	}
}

func cancelReplay(tx *gorm.DB, r wf.ArchiveRecord, at time.Time) error {
	return tx.Exec(`UPDATE rule_replay SET status=CASE WHEN status='PENDING' THEN 'CANCELED' ELSE status END,
        next_attempt_at=NULL,headers=''::bytea,payload=''::bytea,updated_at=?
        WHERE tenant_id=? AND original_mid=? AND reason='MISSING' AND (status='PENDING' OR octet_length(payload)>0)`,
		at, r.TenantID, r.ID).Error
}

func settleArchive(tx *gorm.DB, r wf.ArchiveRecord, at time.Time) error {
	err := cancelReplay(tx, r, at)
	if err != nil {
		return err
	}
	return tx.Exec(`UPDATE rule_archive_gap SET repaired_at=?,updated_at=?
        WHERE tenant_id=? AND record_id=? AND repaired_at IS NULL`, at, at, r.TenantID, r.ID).Error
}

func (s *Store) gap(
	ctx context.Context, tx *gorm.DB, r wf.ArchiveRecord, status, execution string, at time.Time,
) error {
	evidence, err := encode(r)
	if err != nil {
		return err
	}
	auditID := s.id()
	q := tx.Exec(`INSERT INTO rule_archive_gap(id,tenant_id,record_id,rule_id,execution_id,execution_revision,
        record_time,range_end,wire_digest,reason,evidence,audit_id,created_at,updated_at)
        SELECT ?,tenant_id,id,rule_id,execution_id,execution_revision,record_time,record_time+INTERVAL '1 millisecond',
          wire_digest,?,?,?,?,? FROM rule_archive_pending WHERE tenant_id=? AND id=?
        ON CONFLICT (tenant_id,record_id) DO NOTHING`, s.id(), status, evidence, auditID, at, at, r.TenantID, r.ID)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	return s.archiveAudit(ctx, tx, r.TenantID, execution, auditID, "quarantined")
}

func (s *Store) approveReplay(r wf.ArchiveRecord, status string, at time.Time) bool {
	return s.ReplayPolicy > 0 && r.StreamEpoch > 0 && r.StreamSequence > 0 &&
		status == wf.Missing && r.Previous == wf.Missing && r.MayReplay(at)
}
