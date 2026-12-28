package workflow

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func nextBatch(tx *gorm.DB, o *wf.Occurrence) error {
	var row struct {
		ID, RequestID          string
		PositionNo             int
		Devices, RequestDigest []byte
	}
	err := one(tx.Raw(`SELECT id,request_id,position_no,devices,request_digest FROM rule_aggregate_batch
        WHERE tenant_id=? AND read_id=? AND status='PENDING' ORDER BY batch_no LIMIT 1`, o.TenantID,
		o.ReadID).Scan(&row))
	if err != nil {
		return err
	}
	o.PageID, o.RequestID, o.Position = row.ID, row.RequestID, row.PositionNo
	if json.Unmarshal(row.Devices, &o.Devices) != nil {
		return corrupt()
	}
	data, err := encode([]any{o.ID, o.ReadID, o.Correction, o.Start.UTC(), o.End.UTC(), o.Trigger.Aggregate, o.Devices})
	if err != nil || !validDigest(data, row.RequestDigest) {
		return corrupt()
	}
	return nil
}

func pendingValues(tx *gorm.DB, o *wf.Occurrence) error {
	var rows []struct{ Result []byte }
	err := tx.Raw(`SELECT result FROM rule_aggregate_result WHERE tenant_id=? AND occurrence_id=?
        AND settled_at IS NULL AND result_revision=1 ORDER BY position_no LIMIT 32`, o.TenantID, o.ID).Scan(&rows).Error
	if err != nil {
		return err
	}
	o.Values = make([]wf.AggregateValue, len(rows))
	for i, row := range rows {
		if json.Unmarshal(row.Result, &o.Values[i]) != nil {
			return corrupt()
		}
	}
	return nil
}

// SavePage 整页提交首轮统计值。最后一页提交前不允许领取本轮任何业务输入。
func (s *Store) SavePage(ctx context.Context, o wf.Occurrence, p wf.ReadPage) error {
	now := s.now()
	return s.transaction(ctx, o.TenantID, func(_ context.Context, tx *gorm.DB) error {
		retry := !p.DeferUntil.IsZero()
		next := now
		if retry {
			next = p.DeferUntil
		}
		err := one(tx.Exec(`UPDATE rule_occurrence SET lease_until=NULL,next_attempt_at=?,updated_at=?,reason=?
            WHERE tenant_id=? AND id=? AND lease=? AND lease_until>? AND status='READING' AND read_id=?`,
			next, now, p.Reason, o.TenantID, o.ID, o.Lease, now, o.ReadID))
		if err != nil {
			return err
		}
		if retry {
			return postpone(tx, o, next, now)
		}
		for idx := range p.Values {
			v := p.Values[idx]
			if err := s.saveValue(tx, o, v, 1, nil, now); err != nil {
				return err
			}
		}
		done, err := completeBatch(tx, o, nil, now)
		if err != nil || !done {
			return err
		}
		err = one(tx.Exec(`UPDATE rule_aggregate_read SET status='COMPLETE',revision=1,updated_at=?
            WHERE tenant_id=? AND id=? AND status='READING'`, now, o.TenantID, o.ReadID))
		if err != nil {
			return err
		}
		return one(tx.Exec("UPDATE rule_occurrence SET status='READY',updated_at=? WHERE tenant_id=? AND id=?",
			now, o.TenantID, o.ID))
	})
}

func postpone(tx *gorm.DB, o wf.Occurrence, next, now time.Time) error {
	return one(tx.Exec(`UPDATE rule_aggregate_batch SET next_attempt_at=?,updated_at=?
        WHERE tenant_id=? AND id=? AND read_id=? AND request_id=? AND status='PENDING'`,
		next, now, o.TenantID, o.PageID, o.ReadID, o.RequestID))
}

func completeBatch(tx *gorm.DB, o wf.Occurrence, stage []byte, now time.Time) (bool, error) {
	err := one(tx.Exec(`UPDATE rule_aggregate_batch SET stage=?,status='COMPLETE',updated_at=?
        WHERE tenant_id=? AND id=? AND read_id=? AND request_id=? AND status='PENDING'`,
		stage, now, o.TenantID, o.PageID, o.ReadID, o.RequestID))
	if err != nil {
		return false, err
	}
	var pending int
	err = tx.Raw("SELECT 1 FROM rule_aggregate_batch WHERE tenant_id=? AND read_id=? AND status='PENDING' LIMIT 1",
		o.TenantID, o.ReadID).Scan(&pending).Error
	return pending == 0, err
}

func (s *Store) saveValue(
	tx *gorm.DB, o wf.Occurrence, v wf.AggregateValue, revision int64, difference []byte, now time.Time,
) error {
	spec, err := checksum(o.Trigger.Aggregate)
	if err != nil {
		return err
	}
	data, err := encode(v)
	if err != nil {
		return err
	}
	var settled any
	if o.Correction {
		settled = now
	}
	return one(tx.Exec(`INSERT INTO rule_aggregate_result(id,tenant_id,occurrence_id,binding_id,version_id,object_id,
        position_no,window_start,window_end,query_digest,result_revision,result,settled_at,task_id,difference,
        created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, s.id(), o.TenantID, o.ID, o.BindingID, o.VersionID,
		cmp.Or(v.DeviceID, o.BindingID), v.Position, o.Start, o.End, spec[:], revision, data, settled,
		nullID(o.TaskID), difference, now, now))
}

func consumeResult(tx *gorm.DB, o wf.Occurrence, at time.Time) error {
	if o.Correction {
		return corrupt()
	}
	return one(tx.Exec(`UPDATE rule_aggregate_result r SET settled_at=?,updated_at=?
        FROM rule_occurrence o WHERE r.tenant_id=? AND r.occurrence_id=? AND r.position_no=? AND r.result_revision=1
            AND r.settled_at IS NULL AND o.tenant_id=r.tenant_id AND o.id=r.occurrence_id AND o.lease=? AND
        o.lease_until>?
            AND o.status='READY' AND o.deadline_at>?`, at, at, o.TenantID, o.ID, o.Position, o.Lease, at, at))
}

// CompleteOccurrence 仅在所有对象均有明确处置后开放更正。其余页保留本轮次继续处理。
func (s *Store) CompleteOccurrence(ctx context.Context, o wf.Occurrence, status, reason string) error {
	now := s.now()
	return s.transaction(ctx, o.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var next any
		var revision int64
		if status == wf.Succeeded {
			var open int
			err := tx.Raw(`SELECT 1 FROM rule_aggregate_result WHERE tenant_id=? AND occurrence_id=?
                AND settled_at IS NULL LIMIT 1`, o.TenantID, o.ID).Scan(&open).Error
			if err != nil {
				return err
			}
			if open > 0 {
				status = wf.Ready
				next = now
			} else {
				revision = 1
			}
		} else if o.ReadID != "" {
			err := tx.Exec(`UPDATE rule_aggregate_read SET status='FAILED',updated_at=? WHERE tenant_id=? AND id=?
                AND status='READING'`, now, o.TenantID, o.ReadID).Error
			if err != nil {
				return err
			}
		}
		return one(tx.Exec(`UPDATE rule_occurrence SET status=?,reason=?,revision=?,next_attempt_at=?,
        lease_until=NULL,updated_at=?
            WHERE tenant_id=? AND id=? AND lease=? AND lease_until>?`,
			status, reason, revision, next, now, o.TenantID, o.ID, o.Lease, now))
	})
}
